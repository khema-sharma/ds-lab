package lab.ds.logstore;

import lab.ds.logstore.core.IdempotencyKey;
import lab.ds.logstore.core.Store;

/**
 * LogStoreClient transparently connects to a {@link Store} and performs
 * reliable {@code put} and {@code get} operations.
 */
public interface LogStoreClient {

    /**
     * Generates an idempotency key and calls
     * {@link #put(IdempotencyKey, String, String)}.
     * 
     * @param key   Key with which the value must be associated
     * @param value Value to be saved in the store
     * 
     * @throws IllegalArgumentException when key is blank
     * @throws RetryableStoreException  for all failures which can be retied again
     *                                  with the idempotency key provided in the
     *                                  exception
     * 
     */
    public void put(String key, String value) throws RetryableStoreException;

    /**
     * Saves the key-value pair (record) on the quorum
     * 
     * <p>
     * If the put operation is successful then it is guaranteed that the key-value
     * pair has been saved successfully in the nodes which participated in the
     * quorum. There is no guarantee on the remaining nodes, so a read may return a
     * stale value if it reaches a node on which put failed.
     * 
     * <p>
     * If the put operation fails for any reason then the caller must call this
     * method again with the same idempotency key. This ensures that the record gets
     * saved only if it was not previously saved.
     *
     * @throws IllegalArgumentException when key is blank
     * @throws RetryableStoreException  for all failures which can be retied again
     *                                  with the idempotency key provided in the
     *                                  exception
     */
    public void put(IdempotencyKey idempotencyKey, String key, String value) throws RetryableStoreException;

    /**
     * Performs a get on the quorum and returns the first value
     * 
     * <p>
     * Throws {@code RetryableStoreException} if it fails to read a value from the
     * quorum. Since a get operation does not change the state of the store, an
     * idempotency key is not associated with the exception.
     * 
     * @param key Key whose associated value must be fetched
     * @return
     */
    public String get(String key) throws RetryableStoreException;

}
