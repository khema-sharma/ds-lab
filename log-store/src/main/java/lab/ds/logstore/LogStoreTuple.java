package lab.ds.logstore;

public record LogStoreTuple(LogStoreEntrySet dataEntrySet, LogStoreEntrySet cdcEntrySet) {
}
