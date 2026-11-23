package com.wcdk.mqtt.cluster;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/***
* 验证集群日志重启恢复与损坏处理。
* @author wcdk
***/
class ClusterJournalTest {
    @TempDir
    Path directory;

    @Test
    void replaysCompleteRecordsAndReusesIncompleteTailOffset() throws IOException {
        Path path = directory.resolve("cluster.log");
        byte[] original = {1, 2, 3};
        long tail;
        try (ClusterJournal journal = new ClusterJournal(path, 64, (offset, record) -> {})) {
            assertEquals(0, journal.append(original));
            tail = Files.size(path);
        }
        Files.write(path, ByteBuffer.allocate(9).putInt(4).putInt(0).put((byte) 9).array(),
                StandardOpenOption.APPEND);

        List<byte[]> records = new ArrayList<>();
        try (ClusterJournal journal = new ClusterJournal(path, 64, (offset, record) -> records.add(record))) {
            assertEquals(1, records.size());
            assertArrayEquals(original, records.getFirst());
            assertEquals(tail, journal.append(new byte[]{4, 5}));
        }
        records.clear();
        try (ClusterJournal ignored = new ClusterJournal(path, 64, (offset, record) -> records.add(record))) {
            assertEquals(2, records.size());
            assertArrayEquals(new byte[]{4, 5}, records.getLast());
        }
    }

    @Test
    void rejectsCorruptCompleteRecordWithoutTruncatingIt() throws IOException {
        Path path = directory.resolve("cluster.log");
        byte[] corrupted = ByteBuffer.allocate(9).putInt(1).putInt(0).put((byte) 7).array();
        Files.write(path, corrupted);

        assertThrows(IOException.class, () -> new ClusterJournal(path, 64, (offset, record) -> {}));
        assertArrayEquals(corrupted, Files.readAllBytes(path));
    }
}
