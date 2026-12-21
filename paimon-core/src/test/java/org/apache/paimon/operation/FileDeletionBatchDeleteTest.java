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

package org.apache.paimon.operation;

import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.manifest.BinaryIndexManifestEntry;
import org.apache.paimon.manifest.ExpireFileEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.stats.StatsFileHandler;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.FileStorePathFactory;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests for batched file deletion in {@link FileDeletionBase}. */
public class FileDeletionBatchDeleteTest {

    @Test
    public void testCleanDataFilesBatchingDedupAndFallbacks() {
        RecordingFileIO supported = new RecordingFileIO(p -> true);
        TestFileDeletion deletion = createDeletion(supported, mock(IndexFileHandler.class));

        List<Path> paths = new ArrayList<>();
        for (int i = 0; i < 2500; i++) {
            paths.add(new Path("oss://bucket/table/bucket-0/data-" + i + ".parquet"));
        }
        paths.add(paths.get(0)); // duplicate
        deletion.cleanDataFiles(paths);

        assertThat(supported.singleDeletes).isEmpty();
        assertThat(supported.batchDeletes)
                .extracting(List::size)
                .containsExactlyInAnyOrder(1000, 1000, 500);
        assertThat(supported.batchDeletes.stream().flatMap(List::stream))
                .hasSize(2500)
                .doesNotHaveDuplicates();

        // Singleton falls back to single delete.
        supported.batchDeletes.clear();
        Path only = new Path("oss://bucket/table/bucket-0/single.parquet");
        deletion.cleanDataFiles(Collections.singletonList(only));
        assertThat(supported.batchDeletes).isEmpty();
        assertThat(supported.singleDeletes).containsExactly(only);

        // Unsupported FileIO keeps per-file deletion.
        RecordingFileIO unsupported = new RecordingFileIO(p -> false);
        List<Path> hdfs =
                Arrays.asList(new Path("hdfs://ns/t/1.parquet"), new Path("hdfs://ns/t/2.parquet"));
        createDeletion(unsupported, mock(IndexFileHandler.class)).cleanDataFiles(hdfs);
        assertThat(unsupported.batchDeletes).isEmpty();
        assertThat(unsupported.singleDeletes).containsExactlyInAnyOrderElementsOf(hdfs);
    }

    @Test
    public void testCleanDataFilesHandlesMixedSchemesRegardlessOfOrder() {
        RecordingFileIO fileIO =
                new RecordingFileIO(p -> "oss".equalsIgnoreCase(p.toUri().getScheme()));
        TestFileDeletion deletion = createDeletion(fileIO, mock(IndexFileHandler.class));
        Path h1 = new Path("hdfs://ns/t/1.parquet");
        Path h2 = new Path("hdfs://ns/t/2.parquet");
        Path o1 = new Path("oss://bucket/t/1.parquet");
        Path o2 = new Path("oss://bucket/t/2.parquet");

        for (List<Path> order :
                Arrays.asList(Arrays.asList(h1, o1, h2, o2), Arrays.asList(o1, h1, o2, h2))) {
            fileIO.singleDeletes.clear();
            fileIO.batchDeletes.clear();
            deletion.cleanDataFiles(order);
            assertThat(fileIO.singleDeletes).containsExactlyInAnyOrder(h1, h2);
            assertThat(fileIO.batchDeletes).hasSize(1);
            assertThat(fileIO.batchDeletes.get(0)).containsExactly(o1, o2);
        }
    }

    @Test
    public void testPlanManifestsCleanerBatchesIndexFiles() {
        RecordingFileIO fileIO =
                new RecordingFileIO(p -> "oss".equalsIgnoreCase(p.toUri().getScheme()));
        IndexFileHandler indexHandler = mock(IndexFileHandler.class);
        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.indexManifest()).thenReturn("index-manifest-1");

        BinaryIndexManifestEntry e1 = mock(BinaryIndexManifestEntry.class);
        BinaryIndexManifestEntry e2 = mock(BinaryIndexManifestEntry.class);
        when(e1.fileName()).thenReturn("idx-1");
        when(e2.fileName()).thenReturn("idx-2");
        Path p1 = new Path("oss://bucket/table/index/idx-1");
        Path p2 = new Path("oss://bucket/table/index/idx-2");
        when(indexHandler.filePath(e1)).thenReturn(p1);
        when(indexHandler.filePath(e2)).thenReturn(p2);
        when(indexHandler.scan(eq(snapshot), eq(BinaryIndexManifestEntry.FILE_PATH_PROJECTION)))
                .thenReturn(CloseableIterator.adapterForIterator(Arrays.asList(e1, e2).iterator()));

        TestFileDeletion deletion = createDeletion(fileIO, indexHandler);
        deletion.executeAll(deletion.planManifestsCleaner(snapshot, new HashSet<>(), false, false));

        assertThat(fileIO.singleDeletes).isEmpty();
        assertThat(fileIO.batchDeletes).singleElement().isEqualTo(Arrays.asList(p1, p2));
    }

    private static TestFileDeletion createDeletion(
            RecordingFileIO fileIO, IndexFileHandler indexHandler) {
        return new TestFileDeletion(fileIO, indexHandler);
    }

    private static class TestFileDeletion extends FileDeletionBase<Snapshot> {
        private TestFileDeletion(RecordingFileIO fileIO, IndexFileHandler indexHandler) {
            super(
                    fileIO,
                    mock(FileStorePathFactory.class),
                    mock(ManifestFile.class),
                    mock(ManifestList.class),
                    indexHandler,
                    mock(StatsFileHandler.class),
                    false,
                    2,
                    null);
        }

        @Override
        public void cleanDeletedDataFiles(Snapshot snapshot, Predicate<ExpireFileEntry> skipper) {}

        @Override
        public void cleanUnusedManifests(Snapshot taggedSnapshot, Set<String> skippingSet) {}
    }

    private static class RecordingFileIO extends LocalFileIO {
        private final Predicate<Path> batchSupported;
        private final List<Path> singleDeletes = new CopyOnWriteArrayList<>();
        private final List<List<Path>> batchDeletes = new CopyOnWriteArrayList<>();

        private RecordingFileIO(Predicate<Path> batchSupported) {
            this.batchSupported = batchSupported;
        }

        @Override
        public boolean supportsBatchDelete(Path path) {
            return batchSupported.test(path);
        }

        @Override
        public void deleteQuietly(Path file) {
            singleDeletes.add(file);
        }

        @Override
        public void deleteFilesQuietly(List<Path> files) {
            batchDeletes.add(new ArrayList<>(files));
        }
    }
}
