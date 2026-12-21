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

package org.apache.paimon.jindo;

import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.oss.OSSBatchDeleter;
import org.apache.paimon.oss.OSSRetryStrategy;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.StringUtils;

import com.aliyun.oss.ClientBuilderConfiguration;
import com.aliyun.oss.OSSClient;
import com.aliyun.oss.OSSClientBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** OSS native batch-delete implementation loaded from the private plugin directory. */
public class JindoBatchDeleter implements JindoFileIO.BatchDeleter {

    private static final Logger LOG = LoggerFactory.getLogger(JindoBatchDeleter.class);
    private static final int DEFAULT_MAX_ATTEMPTS = 10;
    private static final int DEFAULT_MAX_CONNECTIONS = 32;

    /** Shared client pool for {@code file-io.allow-cache=true}, matching {@link JindoFileIO}. */
    private static final Map<Pair<Options, String>, OSSClient> SHARED_CLIENTS =
            new ConcurrentHashMap<>();

    private Options options;
    private boolean allowCache = true;
    private int batchSize = OSSBatchDeleter.MAX_KEYS_PER_REQUEST;
    private final Map<Pair<Options, String>, OSSClient> localClients = new ConcurrentHashMap<>();
    private final OSSClient fixedClient;

    private final Object lifecycleLock = new Object();
    private boolean closed = false;
    private int inFlight = 0;

    public JindoBatchDeleter() {
        this.fixedClient = null;
    }

    JindoBatchDeleter(OSSClient client, int batchSize) {
        this.fixedClient = client;
        this.allowCache = false;
        this.batchSize = batchSize;
    }

    @Override
    public void configure(Options options, boolean allowCache) {
        this.options = options;
        this.allowCache = allowCache;
        this.batchSize = OSSBatchDeleter.resolveBatchSize(options);
    }

    @Override
    public List<Path> deleteFiles(List<Path> files) {
        synchronized (lifecycleLock) {
            if (closed) {
                return new ArrayList<>(files);
            }
            inFlight++;
        }
        try {
            return OSSBatchDeleter.deleteFiles(
                    files,
                    true,
                    (bucket, endpoint, sample) ->
                            fixedClient != null ? fixedClient : clientFor(bucket, endpoint),
                    batchSize);
        } finally {
            List<OSSClient> toShutdown = Collections.emptyList();
            synchronized (lifecycleLock) {
                if (--inFlight == 0 && closed) {
                    toShutdown = drainOwnedClientsLocked();
                }
            }
            shutdownClients(toShutdown);
        }
    }

    @Override
    public void close() {
        List<OSSClient> toShutdown = Collections.emptyList();
        synchronized (lifecycleLock) {
            if (!closed) {
                closed = true;
                if (inFlight == 0) {
                    toShutdown = drainOwnedClientsLocked();
                }
            }
        }
        shutdownClients(toShutdown);
    }

    private List<OSSClient> drainOwnedClientsLocked() {
        List<OSSClient> clients = new ArrayList<>(localClients.values());
        localClients.clear();
        if (fixedClient != null) {
            clients.add(fixedClient);
        }
        return clients;
    }

    private static void shutdownClients(List<OSSClient> clients) {
        for (OSSClient client : clients) {
            try {
                client.shutdown();
            } catch (Exception e) {
                LOG.warn("Failed to shut down OSS batch delete client.", e);
            }
        }
    }

    @Nullable
    OSSClient clientFor(String bucket, @Nullable String uriEndpoint) {
        String endpoint = resolveEndpoint(options, bucket, uriEndpoint);
        if (options == null
                || endpoint == null
                || StringUtils.isNullOrWhitespaceOnly(options.get("fs.oss.accessKeyId"))
                || StringUtils.isNullOrWhitespaceOnly(options.get("fs.oss.accessKeySecret"))) {
            return null;
        }
        return (allowCache ? SHARED_CLIENTS : localClients)
                .computeIfAbsent(
                        Pair.of(options, endpoint), k -> createDeleteClient(options, endpoint));
    }

    @Nullable
    static String resolveEndpoint(
            @Nullable Options options, String bucket, @Nullable String uriEndpoint) {
        for (String candidate :
                new String[] {
                    uriEndpoint,
                    options == null ? null : options.get("fs.oss.bucket." + bucket + ".endpoint"),
                    options == null ? null : options.get("fs.oss.endpoint")
                }) {
            if (!StringUtils.isNullOrWhitespaceOnly(candidate)) {
                return candidate.trim();
            }
        }
        return null;
    }

    static OSSClient createDeleteClient(Options options, String endpoint) {
        String normalized = endpoint.trim();
        if (!normalized.contains("://")) {
            boolean secure = options.getBoolean("fs.oss.connection.secure.enabled", true);
            normalized = (secure ? "https://" : "http://") + normalized;
        }
        ClientBuilderConfiguration config = new ClientBuilderConfiguration();
        if (options.getBoolean("fs.oss.enhanced-retry.enabled", true)) {
            config.setRetryStrategy(new OSSRetryStrategy());
        }
        config.setMaxErrorRetry(
                OSSBatchDeleter.resolvePositiveInt(
                        options, "fs.oss.attempts.maximum", DEFAULT_MAX_ATTEMPTS));
        if (options.getBoolean("fs.oss.sld.enabled", false)) {
            config.setSLDEnabled(true);
        }
        if (options.containsKey("fs.oss.cname.enabled")) {
            config.setSupportCname(options.getBoolean("fs.oss.cname.enabled", false));
        }
        config.setMaxConnections(
                OSSBatchDeleter.resolvePositiveInt(
                        options, "fs.oss.connection.maximum", DEFAULT_MAX_CONNECTIONS));

        String ak = options.get("fs.oss.accessKeyId");
        String sk = options.get("fs.oss.accessKeySecret");
        String token = options.get("fs.oss.securityToken");
        OSSClientBuilder builder = new OSSClientBuilder();
        OSSClient client =
                (OSSClient)
                        (StringUtils.isNullOrWhitespaceOnly(token)
                                ? builder.build(normalized, ak, sk, config)
                                : builder.build(normalized, ak, sk, token, config));
        String region = options.get("fs.oss.region");
        if (!StringUtils.isNullOrWhitespaceOnly(region)) {
            client.setRegion(region);
        }
        return client;
    }
}
