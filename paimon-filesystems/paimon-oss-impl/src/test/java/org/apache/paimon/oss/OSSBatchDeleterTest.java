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

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;

import com.aliyun.oss.OSSClient;
import com.aliyun.oss.OSSException;
import com.aliyun.oss.model.DeleteObjectsRequest;
import com.aliyun.oss.model.DeleteObjectsResult;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLEncoder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests for {@link OSSBatchDeleter} and {@link OSSFileIO#deleteFilesQuietly(List)}. */
public class OSSBatchDeleterTest {

    @Test
    public void testChunkingBucketGroupingPartialFailureAndDisableFlag() {
        OSSClient client = mock(OSSClient.class);
        List<DeleteObjectsRequest> captured = new ArrayList<>();
        DeleteObjectsResult partial =
                new DeleteObjectsResult(Collections.singletonList("t/dt%3D1/a1.parquet"));
        partial.setEncodingType("url");
        when(client.deleteObjects(any(DeleteObjectsRequest.class)))
                .thenAnswer(
                        inv -> {
                            DeleteObjectsRequest req = inv.getArgument(0);
                            captured.add(req);
                            if (captured.size() == 1) {
                                return partial;
                            }
                            if (captured.size() == 2) {
                                throw new OSSException("throttled");
                            }
                            return new DeleteObjectsResult(req.getKeys());
                        });

        TestBatchOSSFileIO fileIO = new TestBatchOSSFileIO(client);
        Options options = new Options();
        options.set(OSSBatchDeleter.OSS_BATCH_DELETE_SIZE, "2");
        fileIO.configure(CatalogContext.create(options));

        Path a1 = new Path("oss://bucket-a/t/dt=1/a1.parquet");
        Path a2 = new Path("oss://bucket-a/t/dt=1/a2.parquet");
        Path a3 = new Path("oss://bucket-a/t/dt=1/a3.parquet");
        Path b1 = new Path("oss://bucket-b/t/b1.parquet");
        Path root = new Path("oss://bucket-a/");

        assertThat(fileIO.supportsBatchDelete(a1)).isTrue();
        assertThat(fileIO.supportsBatchDelete(root)).isFalse();
        assertThat(fileIO.supportsBatchDelete(new Path("hdfs://ns/t/a"))).isFalse();
        assertThat(fileIO.supportsBatchDelete(new Path("oss://bucket.with.dots/t/a"))).isFalse();
        assertThat(fileIO.supportsBatchDelete(new Path("oss://ak:sk@bucket-a/t/a"))).isFalse();

        fileIO.deleteFilesQuietly(Arrays.asList(a1, b1, a2, a3, root));

        assertThat(captured).hasSize(3);
        assertThat(captured.get(0).isQuiet()).isFalse();
        assertThat(captured.get(0).getEncodingType()).isEqualTo("url");
        assertThat(captured.get(0).getKeys())
                .containsExactly("t/dt=1/a1.parquet", "t/dt=1/a2.parquet");
        assertThat(captured.get(1).getKeys()).containsExactly("t/dt=1/a3.parquet");
        assertThat(captured.get(2).getBucketName()).isEqualTo("bucket-b");
        // a1 succeeded (URL-decoded); a2 omitted from <Deleted>; a3 threw; root invalid key.
        assertThat(fileIO.singleDeletes).containsExactly(root, a2, a3);

        // Disabled flag routes everything to single delete.
        OSSClient unused = mock(OSSClient.class);
        TestBatchOSSFileIO disabledIO = new TestBatchOSSFileIO(unused);
        Options disabledOpts = new Options();
        disabledOpts.set(OSSBatchDeleter.OSS_BATCH_DELETE_ENABLED, "false");
        disabledIO.configure(CatalogContext.create(disabledOpts));
        assertThat(disabledIO.supportsBatchDelete(a1)).isFalse();
        disabledIO.deleteFilesQuietly(Arrays.asList(a1, a2));
        verify(unused, never()).deleteObjects(any());
        assertThat(disabledIO.singleDeletes).containsExactly(a1, a2);
    }

    @Test
    public void testEndToEndWireDeleteObjectsWithSpecialKeysPartialFailureAndRetry()
            throws Exception {
        AtomicInteger batchCalls = new AtomicInteger();
        AtomicReference<String> body = new AtomicReference<>();
        AtomicReference<String> encodingHeader = new AtomicReference<>();
        List<String> singleDeletes = new CopyOnWriteArrayList<>();

        Path p1 = new Path("oss://bucket/t/hour=12%3A00/1.parquet");
        Path p2 = new Path("oss://bucket/t/tz=UTC+8/space name/中文.parquet");
        Path p3 = new Path("oss://bucket/t/failed.parquet");

        HttpServer server =
                HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext(
                "/",
                ex -> {
                    byte[] reqBytes = readAll(ex.getRequestBody());
                    String method = ex.getRequestMethod();
                    String query = ex.getRequestURI().getRawQuery();
                    ex.getResponseHeaders().add("x-oss-request-id", "req-1");
                    if ("POST".equals(method) && query != null && query.contains("delete")) {
                        body.set(new String(reqBytes, UTF_8));
                        encodingHeader.set(ex.getRequestHeaders().getFirst("encoding-type"));
                        if (batchCalls.incrementAndGet() == 1) {
                            respondXml(
                                    ex,
                                    503,
                                    "<Error><Code>QpsLimitExceeded</Code><Message>slow down</Message></Error>");
                        } else {
                            String k1 = encodeKey("t/hour=12%3A00/1.parquet");
                            String k2 = "t/tz=UTC+8/space%20name/" + encodeKey("中文.parquet");
                            respondXml(
                                    ex,
                                    200,
                                    "<DeleteResult><EncodingType>url</EncodingType><Deleted><Key>"
                                            + k1
                                            + "</Key></Deleted><Deleted><Key>"
                                            + k2
                                            + "</Key></Deleted></DeleteResult>");
                        }
                    } else if ("HEAD".equals(method)) {
                        ex.getResponseHeaders().add("Content-Length", "10");
                        ex.getResponseHeaders()
                                .add("Last-Modified", "Thu, 01 Jan 2026 00:00:00 GMT");
                        ex.sendResponseHeaders(200, -1);
                    } else if ("DELETE".equals(method)) {
                        singleDeletes.add(ex.getRequestURI().getPath());
                        ex.sendResponseHeaders(204, -1);
                    } else {
                        ex.sendResponseHeaders(200, -1);
                    }
                    ex.close();
                });
        server.start();
        try {
            Options opts = new Options();
            opts.set("fs.oss.endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
            opts.set("fs.oss.accessKeyId", "ak");
            opts.set("fs.oss.accessKeySecret", "sk");
            opts.set("fs.oss.attempts.maximum", "3");
            opts.set("file-io.allow-cache", "false");
            OSSFileIO fileIO = new OSSFileIO();
            fileIO.configure(CatalogContext.create(opts));
            try {
                fileIO.deleteFilesQuietly(Arrays.asList(p1, p2, p3));
            } finally {
                fileIO.close();
            }
            assertThat(batchCalls).hasValue(2);
            assertThat(encodingHeader.get()).isEqualTo("url");
            assertThat(body.get()).contains("<Quiet>false</Quiet>");
            assertThat(singleDeletes).containsExactly("/bucket/t/failed.parquet");
        } finally {
            server.stop(0);
        }
    }

    @Test
    public void testPercentDecodeAndInterruptSafety() {
        assertThat(OSSBatchDeleter.percentDecode("t/tz=UTC+8/a%20b/%E4%B8%AD%E6%96%87"))
                .isEqualTo("t/tz=UTC+8/a b/中文");
        assertThat(OSSBatchDeleter.percentDecode("t/a%2Bb/bad%ZZ")).isEqualTo("t/a+b/bad%ZZ");

        OSSClient client = mock(OSSClient.class);
        when(client.deleteObjects(any(DeleteObjectsRequest.class)))
                .thenThrow(new RuntimeException(new java.io.InterruptedIOException("cancelled")));
        List<Path> failed =
                OSSBatchDeleter.deleteFiles(
                        Collections.singletonList(new Path("oss://bucket/t/1")),
                        false,
                        (b, e, s) -> client,
                        1000);
        try {
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(failed).isEmpty();
        } finally {
            Thread.interrupted();
        }
    }

    private static byte[] readAll(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[1024];
        for (int n; (n = in.read(buf)) >= 0; ) {
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }

    private static void respondXml(HttpExchange ex, int status, String xml) throws IOException {
        byte[] bytes = ("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n" + xml).getBytes(UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/xml");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static String encodeKey(String key) throws IOException {
        return URLEncoder.encode(key, UTF_8.name()).replace("+", "%20").replace("%2F", "/");
    }

    private static class TestBatchOSSFileIO extends OSSFileIO {
        private final OSSClient client;
        private final List<Path> singleDeletes = new CopyOnWriteArrayList<>();

        private TestBatchOSSFileIO(OSSClient client) {
            this.client = client;
        }

        @Override
        OSSClient ossClient(Path path) {
            return client;
        }

        @Override
        public void deleteQuietly(Path file) {
            singleDeletes.add(file);
        }
    }
}
