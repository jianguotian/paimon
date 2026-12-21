/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.oss;

import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.Pair;

import com.aliyun.oss.OSSClient;
import com.aliyun.oss.model.DeleteObjectsRequest;
import com.aliyun.oss.model.DeleteObjectsResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.InterruptedIOException;
import java.net.URI;
import java.nio.channels.ClosedByInterruptException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Deletes standard OSS objects in batches via native {@code DeleteMultipleObjects}. */
public final class OSSBatchDeleter {

    private static final Logger LOG = LoggerFactory.getLogger(OSSBatchDeleter.class);

    public static final int MAX_KEYS_PER_REQUEST = 1000;
    public static final String OSS_BATCH_DELETE_ENABLED = "fs.oss.batch-delete.enabled";
    public static final String OSS_BATCH_DELETE_SIZE = "fs.oss.batch-delete.size";

    private static final int MAX_KEY_UTF8_BYTES = 1023;
    private static final Pattern VALID_BUCKET_NAME =
            Pattern.compile("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$");

    private OSSBatchDeleter() {}

    /** Resolves an {@link OSSClient} for a bucket group. */
    @FunctionalInterface
    public interface ClientSupplier {
        @Nullable
        OSSClient get(String bucket, @Nullable String endpoint, Path samplePath) throws Exception;
    }

    public static boolean isBatchDeleteEnabled(@Nullable Options options) {
        return options == null || options.getBoolean(OSS_BATCH_DELETE_ENABLED, true);
    }

    public static int resolveBatchSize(@Nullable Options options) {
        return Math.min(
                resolvePositiveInt(options, OSS_BATCH_DELETE_SIZE, MAX_KEYS_PER_REQUEST),
                MAX_KEYS_PER_REQUEST);
    }

    public static int resolvePositiveInt(@Nullable Options options, String key, int defaultValue) {
        if (options == null || !options.containsKey(key)) {
            return defaultValue;
        }
        String raw = options.get(key);
        try {
            int value = Integer.parseInt(raw.trim());
            if (value > 0) {
                return value;
            }
        } catch (NumberFormatException ignored) {
            // fall through to warn
        }
        LOG.warn("Invalid {}='{}', falling back to default {}.", key, raw, defaultValue);
        return defaultValue;
    }

    /** Extract {@code [bucket, endpointOrNull, objectKey]} from an {@code oss://} object path. */
    @Nullable
    public static String[] extractTarget(@Nullable Path path, boolean allowEmbeddedEndpoint) {
        if (path == null) {
            return null;
        }
        URI uri = path.toUri();
        String host = uri.getHost();
        if (!"oss".equalsIgnoreCase(uri.getScheme()) || uri.getUserInfo() != null || host == null) {
            return null;
        }
        int dot = host.indexOf('.');
        String bucket = dot >= 0 ? host.substring(0, dot) : host;
        String endpoint = dot >= 0 ? host.substring(dot + 1) : null;
        if ((dot >= 0 && !allowEmbeddedEndpoint)
                || !VALID_BUCKET_NAME.matcher(bucket).matches()
                || (endpoint != null
                        && (endpoint.isEmpty()
                                || endpoint.startsWith(".")
                                || endpoint.endsWith(".")))) {
            return null;
        }
        String rawPath = uri.getPath();
        String key = rawPath != null && rawPath.startsWith("/") ? rawPath.substring(1) : rawPath;
        if (key == null
                || key.isEmpty()
                || key.endsWith("/")
                || key.charAt(0) == '/'
                || key.charAt(0) == '\\'
                || key.getBytes(StandardCharsets.UTF_8).length > MAX_KEY_UTF8_BYTES) {
            return null;
        }
        return new String[] {bucket, endpoint, key};
    }

    /**
     * Group paths by OSS bucket/endpoint and batch-delete in verbose mode ({@code quiet=false},
     * {@code encoding-type=url}); unconfirmed keys are returned for fallback (see HADOOP-18438).
     */
    public static List<Path> deleteFiles(
            List<Path> files,
            boolean allowEmbeddedEndpoint,
            ClientSupplier clientSupplier,
            int batchSize) {
        if (files == null || files.isEmpty()) {
            return Collections.emptyList();
        }
        Map<Pair<String, String>, Pair<List<Path>, List<String>>> grouped = new LinkedHashMap<>();
        List<Path> fallback = new ArrayList<>();
        for (Path file : files) {
            if (file == null) {
                continue;
            }
            String[] target = extractTarget(file, allowEmbeddedEndpoint);
            if (target == null) {
                fallback.add(file);
                continue;
            }
            Pair<List<Path>, List<String>> group =
                    grouped.computeIfAbsent(
                            Pair.of(target[0], target[1]),
                            k -> Pair.of(new ArrayList<>(), new ArrayList<>()));
            group.getLeft().add(file);
            group.getRight().add(target[2]);
        }

        int step =
                Math.max(
                        1,
                        Math.min(
                                batchSize > 0 ? batchSize : MAX_KEYS_PER_REQUEST,
                                MAX_KEYS_PER_REQUEST));
        for (Map.Entry<Pair<String, String>, Pair<List<Path>, List<String>>> entry :
                grouped.entrySet()) {
            if (Thread.currentThread().isInterrupted()) {
                break;
            }
            String bucket = entry.getKey().getLeft();
            List<Path> paths = entry.getValue().getLeft();
            List<String> keys = entry.getValue().getRight();
            OSSClient client;
            try {
                client = clientSupplier.get(bucket, entry.getKey().getRight(), paths.get(0));
            } catch (Exception e) {
                if (handleError(bucket, paths, e, fallback)) {
                    break;
                }
                continue;
            }
            if (client == null) {
                fallback.addAll(paths);
                continue;
            }
            for (int start = 0; start < keys.size(); start += step) {
                if (Thread.currentThread().isInterrupted()) {
                    break;
                }
                int end = Math.min(start + step, keys.size());
                List<Path> batchPaths = paths.subList(start, end);
                List<String> batchKeys = keys.subList(start, end);
                try {
                    DeleteObjectsRequest req =
                            new DeleteObjectsRequest(bucket)
                                    .withKeys(new ArrayList<>(batchKeys))
                                    .withQuiet(false)
                                    .withEncodingType("url");
                    collectFailedPaths(
                            bucket, batchPaths, batchKeys, client.deleteObjects(req), fallback);
                } catch (Exception e) {
                    if (handleError(bucket, batchPaths, e, fallback)) {
                        break;
                    }
                }
            }
        }
        return fallback;
    }

    private static boolean handleError(
            String bucket, List<Path> batchPaths, Exception e, List<Path> fallback) {
        if (isInterrupted(e)) {
            Thread.currentThread().interrupt();
            return true;
        }
        LOG.warn("OSS batch delete failed on bucket {} ({} keys).", bucket, batchPaths.size(), e);
        fallback.addAll(batchPaths);
        return false;
    }

    private static void collectFailedPaths(
            String bucket,
            List<Path> batchPaths,
            List<String> batchKeys,
            @Nullable DeleteObjectsResult result,
            List<Path> failed) {
        if (result == null || result.getDeletedObjects() == null) {
            failed.addAll(batchPaths);
            return;
        }
        boolean urlEncoded = "url".equalsIgnoreCase(result.getEncodingType());
        Set<String> deleted = new HashSet<>(result.getDeletedObjects().size() * 2 + 1);
        for (String key : result.getDeletedObjects()) {
            if (key != null) {
                deleted.add(urlEncoded ? percentDecode(key) : key);
            }
        }
        int before = failed.size();
        for (int i = 0; i < batchKeys.size(); i++) {
            if (!deleted.contains(batchKeys.get(i))) {
                failed.add(batchPaths.get(i));
            }
        }
        if (failed.size() > before) {
            LOG.warn(
                    "OSS batch delete partially failed on bucket {}: {}/{} keys falling back.",
                    bucket,
                    failed.size() - before,
                    batchKeys.size());
        }
    }

    private static boolean isInterrupted(Throwable t) {
        if (Thread.currentThread().isInterrupted()) {
            return true;
        }
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof InterruptedException
                    || c instanceof InterruptedIOException
                    || c instanceof ClosedByInterruptException) {
                return true;
            }
        }
        return false;
    }

    /** Strict RFC-3986 percent-decoding (UTF-8), preserving literal {@code +}. */
    static String percentDecode(String value) {
        if (value == null || value.indexOf('%') < 0) {
            return value;
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '%' && i + 2 < value.length()) {
                int hi = Character.digit(value.charAt(i + 1), 16);
                int lo = Character.digit(value.charAt(i + 2), 16);
                if (hi >= 0 && lo >= 0) {
                    out.write((hi << 4) | lo);
                    i += 2;
                    continue;
                }
            }
            if (c < 0x80) {
                out.write(c);
            } else {
                byte[] utf8 = String.valueOf(c).getBytes(StandardCharsets.UTF_8);
                out.write(utf8, 0, utf8.length);
            }
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }
}
