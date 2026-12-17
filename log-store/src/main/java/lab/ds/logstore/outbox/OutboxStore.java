package lab.ds.logstore.outbox;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.Optional;
import java.util.TreeMap;
import java.util.Map.Entry;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import lab.ds.logstore.AppendOnlyLogStore.StoreReader;
import lab.ds.logstore.CdcEntry;
import lab.ds.logstore.CdcRecord;
import lab.ds.logstore.LogStoreEntrySet;
import lab.ds.logstore.core.LogStoreEvent;

public final class OutboxStore implements Closeable {

    private static final Logger logger = LoggerFactory.getLogger(OutboxStore.class);

    private final StoreReader storeReader;
    private final Path outboxPath;
    private final Path tmpOutboxPath;

    private final LinkedList<Function<LogStoreEvent, Void>> outboxListeners;

    // Guarded by stateMonitor
    private long lastPublishedCdcOffset;
    private final TreeMap<Long, UnpublishedOutboxEntry> unpublishedEntries;
    private boolean closed;

    private final Object stateMonitor;
    private final ScheduledExecutorService backupExecutorService;

    public OutboxStore(StoreReader reader, File logStore) throws IOException {
        storeReader = reader;

        if (logStore == null || !logStore.isFile()) {
            throw new IllegalArgumentException("Invalid store file. logStore must be a file.");
        }

        String logStoreName = logStore.getName();

        logStoreName = logStoreName.replace("wal-", "");
        logStoreName = logStoreName.replace(".db", "");

        String outboxFileName = "outbox-" + logStoreName;

        outboxPath = Paths.get(logStore.getParent(), outboxFileName + ".bin");
        tmpOutboxPath = Paths.get(logStore.getParent(), outboxFileName + ".tmp");

        unpublishedEntries = new TreeMap<>();
        outboxListeners = new LinkedList<>();

        lastPublishedCdcOffset = 0;
        closed = false;

        stateMonitor = new Object();

        loadState();

        backupExecutorService = Executors.newScheduledThreadPool(1);
        backupExecutorService.scheduleWithFixedDelay(this.new OutboxBackupThread(), 0, 3, TimeUnit.SECONDS);
    }

    @Override
    public void close() throws IOException {
        closed = true;

        saveUnpublishedCdcEntries();

        backupExecutorService.shutdownNow();

        try {
            if (!backupExecutorService.awaitTermination(3, TimeUnit.SECONDS)) {
                logger.warn("Outbox backup service timeout while awaiting for its termination.");
            }
        } catch (InterruptedException e) {
            logger.error("An error occurred while awaiting termination of outbox backup service.", e);
        } finally {
            backupExecutorService.close();
        }
    }

    public void recordInserted(LogStoreEntrySet cdcRecordSet) {
        synchronized (stateMonitor) {
            if (closed) {
                return;
            }

            unpublishedEntries.putIfAbsent(cdcRecordSet.offset(), new UnpublishedOutboxEntry(
                    ((CdcEntry) cdcRecordSet.entry()).record().timestamp(), cdcRecordSet.offset()));
        }
    }

    public void registerListener(Function<LogStoreEvent, Void> listener) {
        if (listener == null) {
            throw new IllegalArgumentException("listener cannot be null.");
        }

        outboxListeners.add(listener);
    }

    public void publishEvents() {
        synchronized (stateMonitor) {
            Iterator<Entry<Long, UnpublishedOutboxEntry>> entriesItr = unpublishedEntries.entrySet().iterator();

            while (entriesItr.hasNext()) {
                try {
                    publishCdcEntry(entriesItr.next().getValue());
                    entriesItr.remove();
                } catch (Throwable t) {
                    logger.error("An error occurred while publishing an outbox event.", t);
                }
            }

            saveUnpublishedCdcEntries();
        }
    }

    public long getLastPublishedCdcOffset() {
        return lastPublishedCdcOffset;
    }

    private void loadState() throws IOException {
        if (!Files.exists(outboxPath) || Files.size(outboxPath) == 0) {
            return;
        }

        try (RandomAccessFile outbox = new RandomAccessFile(outboxPath.toFile(), "r")) {
            long offset = outbox.readLong();
            int size = outbox.readInt();

            synchronized (stateMonitor) {
                lastPublishedCdcOffset = offset;

                if (size <= 0) {
                    return;
                }

                for (int i = 0; i < size; i++) {
                    UnpublishedOutboxEntry entry = UnpublishedOutboxEntry.createFromInput(outbox);
                    unpublishedEntries.put(entry.offset(), entry);
                }
            }
        }
    }

    private void publishCdcEntry(UnpublishedOutboxEntry entry) {
        if (duplicatePublish(entry)) {
            logger.info("CDC entry at offset " + entry.offset() + " already published, won't publish again.");
        }

        long eventId = entry.id();
        long offset = entry.offset();

        Optional<CdcRecord> cdcRecord = Optional.empty();

        try {
            cdcRecord = storeReader.readCdcRecordAt(offset);
        } catch (IOException e) {
            logger.error("Error while fetching CDC entry for log at offset " +
                    offset + ": "
                    + e.getMessage(), e);
        }

        if (cdcRecord.isPresent() && cdcRecord.get().timestamp() == eventId) {
            final Optional<CdcRecord> theRecord = cdcRecord;

            outboxListeners.forEach(listener -> {
                try {
                    listener.apply((LogStoreEvent) theRecord.get().event());
                } catch (Exception e) {
                    logger.error("Ignoring the error that occurred whilst calling outbox listener: "
                            + e.getMessage(), e);
                }
            });

            lastPublishedCdcOffset = offset;
            return;
        }

        throw new IllegalStateException(
                "No or unmatched CDC entry found at offset: " + offset + " with eventId: " + eventId);
    }

    private boolean duplicatePublish(UnpublishedOutboxEntry entry) {
        return (entry.offset() <= lastPublishedCdcOffset);
    }

    private void saveUnpublishedCdcEntries() {
        synchronized (stateMonitor) {
            try (OutputStream stream = Files.newOutputStream(tmpOutboxPath, StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {

                int totalBytes = Long.BYTES + Integer.BYTES
                        + (unpublishedEntries.size() * (UnpublishedOutboxEntry.BYTES));

                ByteBuffer outboxBuffer = ByteBuffer.allocate(totalBytes)
                        .putLong(lastPublishedCdcOffset)
                        .putInt(unpublishedEntries.size());

                if (!unpublishedEntries.isEmpty()) {
                    unpublishedEntries.values().forEach(entry -> entry.writeEntry(outboxBuffer));
                }

                stream.write(outboxBuffer.array());
                stream.flush();

            } catch (IOException e) {
                logger.error("An error occurred whilst save temporary outbox, the actual outbox will be out-of-sync: "
                        + e.getMessage(), e);
                return;
            }

            try {
                Files.move(tmpOutboxPath, outboxPath, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException e) {
                logger.error("An error occurred whilst saving outbox, : " + e.getMessage(), e);
            }
        }
    }

    private class OutboxBackupThread extends Thread {

        private OutboxBackupThread() {
            super();
            setDaemon(true);
        }

        @Override
        public void run() {
            saveUnpublishedCdcEntries();
        }

    }

}