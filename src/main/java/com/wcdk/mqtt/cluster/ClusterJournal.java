package com.wcdk.mqtt.cluster;

import java.util.ArrayList;
import java.util.List;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.zip.CRC32C;

/***
* 集群日志的本地存储。调用方在专用磁盘线程执行操作。
* @author wcdk
***/
final class ClusterJournal implements AutoCloseable {
    private static final int HEADER_BYTES = Integer.BYTES * 2;

    private final FileChannel channel;
    private final FileLock lock;
    private final int maxRecordBytes;
    private boolean failed;

    interface RecordReader {
        void accept(long offset, byte[] record) throws IOException;
    }

    /** 打开并检查日志，仅截断未写完的尾记录。 */
    ClusterJournal(Path path, int maxRecordBytes, RecordReader reader) throws IOException {
        if (maxRecordBytes <= 0) {
            throw new IllegalArgumentException("集群日志记录上限必须大于零");
        }
        this.maxRecordBytes = maxRecordBytes;
        channel = FileChannel.open(path, StandardOpenOption.CREATE,
                StandardOpenOption.READ, StandardOpenOption.WRITE);
        try {
            lock = channel.tryLock();
            if (lock == null) {
                throw new IOException("集群日志已被其他进程使用");
            }
            recover(reader);
        } catch (IOException | RuntimeException failure) {
            try {
                channel.close();
            } catch (IOException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    /** 在本地刷盘成功后返回记录偏移。 */
    synchronized long append(byte[] record) throws IOException {
        return appendAll(List.of(record)).get(0);
    }

    /***
    * 批量追加记录并只刷盘一次，供组提交使用。
    * @author wcdk
    * @param records 记录列表
    * @return 每条记录的起始偏移
    ***/
    synchronized List<Long> appendAll(List<byte[]> records) throws IOException {
        if (failed) {
            throw new IOException("集群日志写入失败，必须重新打开后才能写入");
        }
        if (records == null || records.isEmpty()) {
            return List.of();
        }
        for (byte[] record : records) {
            if (record == null || record.length == 0 || record.length > maxRecordBytes) {
                throw new IllegalArgumentException("集群日志记录长度超限");
            }
        }
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        List<Long> offsets = new ArrayList<>(records.size());
        try {
            for (byte[] record : records) {
                offsets.add(channel.position());
                header.clear();
                header.putInt(record.length).putInt(checksum(record)).flip();
                writeFully(header);
                writeFully(ByteBuffer.wrap(record));
            }
            channel.force(true);
            return offsets;
        } catch (IOException failure) {
            failed = true;
            throw failure;
        }
    }

    /***
    * 写入状态快照后清空日志，完成一次压缩点。
    * @author wcdk
    ***/
    synchronized void truncate() throws IOException {
        if (failed) {
            throw new IOException("集群日志写入失败，必须重新打开后才能写入");
        }
        channel.truncate(0);
        channel.position(0);
        channel.force(true);
    }

    /***
    * 返回当前日志字节数。
    * @author wcdk
    * @return 日志长度
    ***/
    synchronized long size() throws IOException {
        return channel.size();
    }

    private void recover(RecordReader reader) throws IOException {
        long size = channel.size();
        ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        while (channel.position() < size) {
            long offset = channel.position();
            if (size - offset < HEADER_BYTES) {
                truncateIncompleteTail(offset);
                return;
            }
            header.clear();
            readFully(header);
            header.flip();
            int length = header.getInt();
            int expectedChecksum = header.getInt();
            if (length <= 0 || length > maxRecordBytes) {
                throw new IOException("集群日志记录长度无效，偏移：" + offset);
            }
            if (size - channel.position() < length) {
                truncateIncompleteTail(offset);
                return;
            }
            byte[] record = new byte[length];
            readFully(ByteBuffer.wrap(record));
            if (checksum(record) != expectedChecksum) {
                throw new IOException("集群日志校验失败，偏移：" + offset);
            }
            reader.accept(offset, record);
        }
    }

    private void truncateIncompleteTail(long offset) throws IOException {
        channel.truncate(offset);
        channel.force(true);
    }

    private void readFully(ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            if (channel.read(buffer) < 0) {
                throw new EOFException("集群日志读取提前结束");
            }
        }
    }

    private void writeFully(ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private static int checksum(byte[] record) {
        CRC32C checksum = new CRC32C();
        checksum.update(record, 0, record.length);
        return (int) checksum.getValue();
    }

    @Override
    public synchronized void close() throws IOException {
        try (FileChannel ignored = channel) {
            if (lock.isValid()) {
                lock.release();
            }
        }
    }
}
