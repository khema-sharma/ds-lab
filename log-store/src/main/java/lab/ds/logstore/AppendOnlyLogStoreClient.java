package lab.ds.logstore;

import java.io.Closeable;
import java.io.IOException;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.Parameters;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import lab.ds.logstore.core.IdempotencyKey;

/**
 * Client that puts and gets from a quorum of {@code AppendOnlyLogStore} nodes.
 * <p>
 * The constructor {@code AppendOnlyLogStoreClient(int size)} creates a client
 * with {@code size} number of {@code AppendOnlyLogStore} nodes. 80% of the
 * nodes form a quorum. The default constructore
 * {@code AppendOnlyLogStoreClient()} creares a client with 3 nodes.
 * 
 * An opertation can fail due to following reasons:
 * <ul>
 * <li>Stores fail deterministically to perform the operation -
 * {@code QuorumNotReachedException} is thrown
 * <li>Stores did not respond within a stipulated deadline of 3 seconds -
 * {@code OperationStateUnknownException} is thrown
 * <li>Stores have been cut off due to overload - {@code StoreBusyException} is
 * thrown
 * </ul>
 * 
 * In all the above cases the exceptions include {@code IdempotencyKey} so that
 * callers can retry the operation with same key.
 * 
 */
@Path("/store")
public final class AppendOnlyLogStoreClient implements LogStoreClient, Closeable {

    private static final Logger logger = LoggerFactory.getLogger(AppendOnlyLogStoreClient.class.getSimpleName());

    private static final int DEFAULT_POOL_SIZE = 3;
    static final int MINIMUM_POOL_SIZE = 3;
    static final long QUORUM_TIMOUT_NANOS;

    static {
        // The putWithRetries will be capped atmost by (PUT_TASK_EXPIRT_NANOS *
        // MAX_RETRIES) ns.
        //
        // For each node this time is spent in parallel
        QUORUM_TIMOUT_NANOS = (ResilientNode.MAX_RETRIES * ResilientNode.PUT_TASK_TIMEOUT_NANOS)
                // 2 backoffs
                + TimeUnit.SECONDS.toNanos(2);
    }

    final ArrayList<ResilientNode> nodes;
    private final int poolSize;
    private final int quorumSize;

    final ExecutorService quorumExecutorService;

    public AppendOnlyLogStoreClient() throws StoreInitializationException, IOException {
        this(DEFAULT_POOL_SIZE);
    }

    public AppendOnlyLogStoreClient(int size) throws StoreInitializationException, IOException {
        this(size, null);
    }

    AppendOnlyLogStoreClient(AppendOnlyLogStore[] quorum) throws StoreInitializationException, IOException {
        this(-1, quorum);
    }

    private AppendOnlyLogStoreClient(int capacity, AppendOnlyLogStore[] stores) throws StoreInitializationException {
        int size = (stores != null ? stores.length : capacity);

        if (size < MINIMUM_POOL_SIZE) {
            throw new IllegalArgumentException("Pool size must be atleast 3.");
        }

        poolSize = size;
        quorumSize = (poolSize * 4) / 5;

        quorumExecutorService = createPoolExecutorService();

        nodes = new ArrayList<>(poolSize);
        for (int i = 0; i < poolSize; i++) {
            nodes.add(new ResilientNode((stores == null ? new AppendOnlyLogStore() : stores[i])));
        }
    }

    /**
     * (non-Javadoc)
     * 
     * @see lab.ds.logstore.LogStoreClient#put(java.lang.String, java.lang.String)
     */
    @POST
    @Path("/put")
    @Operation(summary = "Performs a put operation on the quorum.", description = "Puts the given key-value pair on the nodes participating in the quorum. A call succeeds only when all nodes in the quorum confirm a successful save. In case of any transient failure, such as a node being busy, the API throws RetryableStoreException with an idempotency key. In such case the caller must call put method which takes idempotency key which ensures that duplicate key-value pair does not get inserted again. In case of any issues with the method parameters the method throws IllegalArgumentException.")
    @Parameters({
            @Parameter(name = "key", in = ParameterIn.QUERY, allowEmptyValue = false, description = "Key which must be associated with the value", required = true),
            @Parameter(name = "value", in = ParameterIn.QUERY, allowEmptyValue = false, description = "Value to be stored", required = true)
    })
    @Override
    public void put(String key, String value) throws RetryableStoreException {
        put(new IdempotencyKey(UUID.randomUUID().toString()), key, value);
    }

    /**
     * (non-Javadoc)
     * 
     * @see lab.ds.logstore.LogStoreClient#put(lab.ds.logstore.core.IdempotencyKey,
     *      java.lang.String, java.lang.String)
     */
    @POST
    @Path("/idempotency-put")
    @Operation(summary = "Performs an idempotency put operation on the quorum.", description = "Nodes participating in the quorum ensure that a duplicate record is not inserted if previous put operation with same idempotency key had succeeded.")
    @Parameters({
            @Parameter(name = "idempotency-key", in = ParameterIn.QUERY, allowEmptyValue = false, description = "Idempotency key"),
            @Parameter(name = "key", in = ParameterIn.QUERY, allowEmptyValue = false, description = "Key which must be associated with the value", required = true),
            @Parameter(name = "value", in = ParameterIn.QUERY, allowEmptyValue = false, description = "Value to be stored", required = true)
    })
    @Override
    public void put(IdempotencyKey idempotencyKey, String key, String value) throws RetryableStoreException {
        doQuorumOperation(newCallablePutFactory(idempotencyKey, key, value));
    }

    @GET
    @Operation(summary = "Get the value associated with the given key", description = "Fetches the value from the nodes participating in the quorum and returns the first value. Returns `null` if key is not present in the nodes participating in the quorum.")
    @Parameters({
            @Parameter(name = "key", in = ParameterIn.QUERY, description = "Key whose associated value must be fetched")
    })
    @Override
    public String get(String key) throws RetryableStoreException {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("key cannot be blank.");
        }

        List<Future<String>> quorumResults = doQuorumOperation(newCallableGetFactory(key));

        return quorumResults.stream()
                .filter(f -> f.state().equals(Future.State.SUCCESS))
                .findAny()
                .get().resultNow();
    }

    @Override
    public void close() throws IOException {
        quorumExecutorService.shutdown();

        try {
            if (!quorumExecutorService.awaitTermination(QUORUM_TIMOUT_NANOS, TimeUnit.NANOSECONDS)) {
                logger.warn("Node tasks were still running even after await; interrupting");
                quorumExecutorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            quorumExecutorService.shutdownNow();
            Thread.currentThread().interrupt();
        }

        nodes.forEach(store -> {
            try {
                store.close();
            } catch (IOException e) {
                logger.error("An error occurred while closing the store: " + e.getMessage(), e);
            }
        });
    }

    boolean allCircuitsInState(ResilientNode.State state) {
        for (ResilientNode node : nodes) {
            if (!node.getCircuitState().equals(state)) {
                return false;
            }
        }

        return true;
    }

    void internalWaitUntilStateSwitchThreshold() {
        nodes.forEach(node -> node.internalTickLastTrippedBackwardsBy(9));
    }

    private <T> List<Future<T>> doQuorumOperation(StoreCallableFactory<T> factory) throws RetryableStoreException {
        IdempotencyKey idempotencyKey = null;

        if (factory.idempotentCallable()) {
            idempotencyKey = (factory instanceof IdempotencyKeyProvider
                    ? ((IdempotencyKeyProvider) factory).getIdempotencyKey()
                    : null);

            if (idempotencyKey == null || idempotencyKey.key() == null ||
                    idempotencyKey.key().isBlank()) {
                throw new IllegalArgumentException("idempotencyKey cannot be null.");
            }
        }

        resetCircuits();

        logger.info(MessageFormat.format("Attempting the {0} operation on the quorum...", factory.operationName()));
        failIfQuorumIsBusy(idempotencyKey);

        ExecutorCompletionService<T> opCompletionService = new ExecutorCompletionService<>(quorumExecutorService);

        long deadline = System.nanoTime() + QUORUM_TIMOUT_NANOS;
        boolean quorumReached = false;

        List<Future<T>> opFutures = nodes.stream()
                .map(decoratedNode -> opCompletionService.submit(() -> factory.newStoreCallable(decoratedNode).call()))
                .collect(Collectors.toList());

        try {
            int successCount = 0;
            int failureCount = 0;

            int unknownStateErrors = 0;
            int openCircuitErrors = 0;

            List<Throwable> causes = new ArrayList<>();

            while (successCount < quorumSize && (poolSize - failureCount) >= quorumSize
                    && (successCount + failureCount + unknownStateErrors) < poolSize) {
                Future<T> futureOp = opCompletionService.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);

                if (futureOp == null) {
                    throw new OperationStateUnknownException(idempotencyKey,
                            "Timeout while awaiting response from quorum", causes);
                }

                if (succeededOperation(futureOp)) {
                    successCount++;
                } else {
                    Throwable executionException = futureOp.exceptionNow();

                    if (executionException instanceof IllegalArgumentException
                            || executionException instanceof IllegalStateException) {
                        throw (RuntimeException) executionException;
                    }

                    causes.add(executionException);

                    if (executionException instanceof OperationStateUnknownException) {
                        // An unknown state can't count toward quorum failures
                        unknownStateErrors++;
                    } else {
                        failureCount++;

                        if (executionException instanceof CircuitOpenException) {
                            openCircuitErrors++;
                        }
                    }
                }
            }

            if (successCount < quorumSize) {
                logger.error(
                        MessageFormat.format("The {0} operation failed, did not get the confirmation from the quorum",
                                factory.operationName()));

                if (unknownStateErrors > 0) {
                    throw new OperationStateUnknownException(idempotencyKey,
                            "Unable to determine the state of the " + factory.operationName() + " operation", causes);
                }

                if (successCount == 0 && openCircuitErrors == poolSize) {
                    throw new StoreBusyException(idempotencyKey);
                }

                throw new QuorumNotReachedException(idempotencyKey, "Failed to save record", causes);
            }

            quorumReached = true;
            logger.info(MessageFormat.format(" {0} operation on the quorum was successful", factory.operationName()));

            return opFutures;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OperationStateUnknownException(idempotencyKey, e);
        } finally {
            if (!quorumReached) {
                opFutures.forEach(future -> future.cancel(true));
            }
        }
    }

    private StoreCallableFactory<Long> newCallablePutFactory(IdempotencyKey idempotencyKey, String key, String value) {
        StoreCallableFactory<Long> factory = new StoreCallableFactory<Long>() {
            @Override
            public String operationName() {
                return "put";
            }

            @Override
            public boolean idempotentCallable() {
                return true;
            }

            @Override
            public IdempotencyKey getIdempotencyKey() {
                return idempotencyKey;
            }

            @Override
            public StoreCallable<Long> newStoreCallable(ResilientNode node) {
                return new CallablePut(idempotencyKey) {
                    @Override
                    public Long call() throws Exception {
                        return node.put(idempotencyKey, key, value);
                    }
                };
            }
        };

        return factory;
    }

    private StoreCallableFactory<String> newCallableGetFactory(String key) {
        StoreCallableFactory<String> factory = new StoreCallableFactory<String>() {
            @Override
            public String operationName() {
                return "get";
            }

            @Override
            public StoreCallable<String> newStoreCallable(ResilientNode node) {
                return new CallableGet() {
                    @Override
                    public String call() throws Exception {
                        return node.get(key);
                    }
                };
            }
        };
        return factory;
    }

    private void resetCircuits() {
        nodes.forEach(node -> node.resetCircuit());
    }

    private void failIfQuorumIsBusy(IdempotencyKey idempotencyKey) throws StoreBusyException {
        long totalAccessible = nodes.stream().filter(node -> node.accessible()).count();

        if (totalAccessible < quorumSize) {
            logger.warn("Quorum has been cut off, backing off...");
            throw new StoreBusyException(idempotencyKey);
        }
    }

    private boolean succeededOperation(Future<?> future) {
        return switch (future.state()) {
            case SUCCESS -> true;
            default -> false;
        };
    }

    private ExecutorService createPoolExecutorService() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }

    private static class CircuitOpenException extends Exception {

        public CircuitOpenException(AppendOnlyLogStore node) {
            super();
        }

    }

    static class OperationRuntimeException extends RuntimeException {

        public OperationRuntimeException(AppendOnlyLogStore node, String message, List<Throwable> causes) {
            super(message);

            if (causes != null) {
                causes.forEach(this::addSuppressed);
            }
        }

    }

    static interface IdempotencyKeyProvider {

        default IdempotencyKey getIdempotencyKey() {
            return null;
        }

    }

    static interface StoreCallableFactory<T> extends IdempotencyKeyProvider {

        default boolean idempotentCallable() {
            return false;
        }

        String operationName();

        StoreCallable<T> newStoreCallable(ResilientNode node);

    }

    static interface StoreCallable<T> extends Callable<T> {

        String name();

    }

    static abstract class CallableGet implements StoreCallable<String> {

        @Override
        public String name() {
            return "get";
        }

    }

    static abstract class CallablePut implements IdempotencyKeyProvider, StoreCallable<Long> {

        private final IdempotencyKey idempotencyKey;

        CallablePut(IdempotencyKey idempotencyKey) {
            this.idempotencyKey = idempotencyKey;
        }

        @Override
        public String name() {
            return "put";
        }

        @Override
        public IdempotencyKey getIdempotencyKey() {
            return idempotencyKey;
        }

    }

    /**
     * Decorates {@code AppendOnlyStore} to add resiliency to its operations.
     * <p>
     * Circuit Breaker protectx the downstream store from getting overloaded by
     * tripping the circuit when store operations throw errors.
     * 
     */
    static class ResilientNode {

        private static Logger logger = LoggerFactory.getLogger(ResilientNode.class.getSimpleName());

        static final int CIRCUIT_TRIP_THRESHOLD = 3;
        static final int MAX_RETRIES = 3;

        private static final long RESET_TIME_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(3 * MAX_RETRIES);
        private static final long PUT_TASK_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(3);

        private static final int RETRY_JITTER_MAX_MILLIS = 1000;

        enum State {
            Closed, HalfOpen, Probing, Open
        }

        private record CurrentState(State state, long openedAt, AtomicInteger failures) {
        }

        final ExecutorService putExecutor;
        private final AppendOnlyLogStore node;
        private final AtomicReference<CurrentState> currentState;

        public ResilientNode(AppendOnlyLogStore store) {
            node = store;

            currentState = new AtomicReference<CurrentState>(
                    new CurrentState(State.Closed, Long.MIN_VALUE, new AtomicInteger()));

            putExecutor = Executors.newVirtualThreadPerTaskExecutor();
        }

        /**
         * Puts the given key-value pair (record) to the wrapped
         * {@code AppendOnlyLogStore}.
         * 
         * <p>
         * This method's execution path varies depending on the node's circuit state
         * (Closed/Opened/Half Opened</b>).
         * <br/>
         * <b>Closed</b>: If circuit is closed then it calls store's put method from
         * inside a retry loop (3 iterations in its current shape). Failure repeats the
         * iteration, whereas a success will immediately return. If the retry loop
         * exhausts, because each attempt failed, then the circuit gets opened.
         *
         * <b>Open</b>: If the circuit is open then there is no retry loop. The method
         * simply throws
         * {@code CircuitOpenException} immediately.
         * 
         * <b>Half-open</b>: It the circuit is half-open then it tries to move to
         * probing state. If it fails (because some other put is currently probing) then
         * it throws {@code CircuitOpenException}. If it succeeds in moving
         * to probing state then it calls the store's put method once. If call succeeds
         * then the circuit gets closed else it gets opened again.
         * 
         * A note on retry loop:
         * <ul>
         * <li>In each iteration, the store's put is executed asynchronously, guarded by
         * a
         * timeout (3 seconds in its current form)
         * <li>If the call does not complete within this stipulated deadline then the
         * task is canceled and the retry loop continues with next attempt
         * <li>If all the attempts fail with timeout then
         * {@code OperationStateUnknownException} is thrown
         * <li>Each iteration waits for a jittered random period before continuing to
         * the
         * next
         * </ul>
         * 
         * @param idempotencyKey
         * @param key
         * @param value
         * @throws CircuitOpenException
         * @throws IOException
         */
        public Long put(IdempotencyKey idempotencyKey, String key, String value)
                throws CircuitOpenException, IOException {
            logger.info(" performing put on " + node.id() + "...");

            StoreCallable<Long> callablePut = new AppendOnlyLogStoreClient.CallablePut(idempotencyKey) {

                @Override
                public Long call() throws Exception {
                    return node.put(idempotencyKey, key, value);
                }

            };

            return doOperation(callablePut);
        }

        public String get(String key) throws CircuitOpenException, IOException {
            logger.info(" performing get on " + node.id() + "...");

            StoreCallable<String> callableGet = new AppendOnlyLogStoreClient.CallableGet() {
                @Override
                public String call() throws Exception {
                    return node.get(key);
                }
            };

            return doOperation(callableGet);
        }

        public void close() throws IOException {
            putExecutor.shutdownNow();

            try {
                putExecutor.awaitTermination(PUT_TASK_TIMEOUT_NANOS, TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                node.close();
            }
        }

        State getCircuitState() {
            return currentState.get().state();
        }

        private void resetCircuit() {
            CurrentState cState = currentState.get();
            boolean timeLapsed = (System.nanoTime() - cState.openedAt()) >= RESET_TIME_INTERVAL_NANOS;

            if (cState.state() == State.Open && timeLapsed) {
                if (currentState.compareAndSet(cState,
                        new CurrentState(State.HalfOpen, cState.openedAt(), new AtomicInteger()))) {
                    logger.info(node.id() + "'s' circuit was reset");
                }
            }
        }

        private <T> T doOperation(StoreCallable<T> callable) throws CircuitOpenException, IOException {
            return switch (currentState.get().state()) {
                case Open, Probing -> throw new CircuitOpenException(node);
                case HalfOpen -> doProbeOnce(callable);
                case Closed -> doWithRetries(callable);
            };
        }

        private <T> T doProbeOnce(StoreCallable<T> callable) throws CircuitOpenException, IOException {
            if (!transitionState(State.HalfOpen, State.Probing)) {
                logger.error(node.id() + " could not be probed, some other thread has already started the probing");
                throw new CircuitOpenException(node);
            }

            T result = null;
            boolean succeeded = false;

            IdempotencyKey idempotencyKey = (callable instanceof IdempotencyKeyProvider
                    ? ((IdempotencyKeyProvider) callable).getIdempotencyKey()
                    : null);

            try {
                result = doWithTimeout(callable);
                succeeded = true;

                return result;
            } catch (InterruptedException | TimeoutException e) {
                throw new OperationStateUnknownException(idempotencyKey,
                        "Couldn't determine the result of the slow " + callable.name() + " task.", e);
            } catch (IllegalArgumentException | IllegalStateException e) {
                succeeded = true;
                throw e;
            } catch (IOException e) {
                throw e;
            } catch (RuntimeException e) {
                throw new IOException(e);
            } finally {
                transitionState(State.Probing, succeeded ? State.Closed : State.Open);
            }
        }

        private <T> T doWithRetries(StoreCallable<T> callable) throws CircuitOpenException, IOException {
            T result = null;

            int unknowStateErrors = 0;
            int attempts = 0;

            boolean successful = false;

            List<Throwable> opExceptions = new ArrayList<>();
            AtomicInteger failures = currentState.get().failures();

            IdempotencyKey idempotencyKey = (callable instanceof IdempotencyKeyProvider)
                    ? ((IdempotencyKeyProvider) callable).getIdempotencyKey()
                    : null;

            do {
                try {
                    if (Thread.currentThread().isInterrupted()) {
                        opExceptions.add(new InterruptedException(
                                "  " + callable.name() + " on node " + node.id() + " was interrupted"));
                        break;
                    }

                    // Could get opened by other threads
                    if (!circuitClosed()) {
                        if (attempts == 0) {
                            throw new CircuitOpenException(node);
                        }

                        break;
                    }

                    result = doWithTimeout(callable);

                    successful = true;
                    failures.set(0);

                    break;
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();

                    throw new OperationStateUnknownException(idempotencyKey,
                            "  " + callable.name() + " operation interrupted on node " + node.id(), ie);
                } catch (TimeoutException | IOException e) {
                    if (failures.incrementAndGet() >= CIRCUIT_TRIP_THRESHOLD) {
                        logger.error("  " + callable.name() + " operation failed on node " + node.id()
                                + ", opening its circuit");
                        transitionState(State.Closed, State.Open);
                    }

                    attempts++;
                    opExceptions.add(e);

                    if (!(e instanceof IOException)) {
                        unknowStateErrors++;
                    }

                    if (attempts < MAX_RETRIES) {
                        backOffExponentially(attempts);
                    }
                } catch (CircuitOpenException | IllegalArgumentException | IllegalStateException e) {
                    throw e;
                } catch (Exception e) {
                    transitionState(State.Closed, State.Open);

                    throw new OperationStateUnknownException(idempotencyKey,
                            "Could not detemine the state of the " + callable.name() + " operation on node "
                                    + node.id(),
                            e);
                }
            } while (attempts < MAX_RETRIES);

            if (!successful) {
                if (unknowStateErrors > 0) {
                    throw new OperationStateUnknownException(idempotencyKey,
                            "Could not detemine the state of the " + callable.name() + " operation on node "
                                    + node.id(),
                            opExceptions);
                }

                String err = callable.name() + " operation on " + node.id() + " failed";
                throw new OperationRuntimeException(node, err, opExceptions);
            }

            return result;
        }

        <T> T doWithTimeout(StoreCallable<T> callable) throws IOException, TimeoutException, InterruptedException {
            Future<T> opFuture = putExecutor.submit(() -> callable.call());

            try {
                return opFuture.get(PUT_TASK_TIMEOUT_NANOS, TimeUnit.NANOSECONDS);

            } catch (InterruptedException e) {
                opFuture.cancel(true);
                Thread.currentThread().interrupt();

                throw e;
            } catch (TimeoutException e) {
                logger.warn(" timeout in node " + node.id() + "'s " + callable.name());

                opFuture.cancel(true);
                throw e;

            } catch (ExecutionException e) {
                if (e.getCause() instanceof IOException io) {
                    throw io;
                }

                if (e.getCause() instanceof RuntimeException re) {
                    throw re;
                }

                throw new IOException(e);
            }

        }

        private void internalTickLastTrippedBackwardsBy(int ticksInSeconds) {
            CurrentState cState = currentState.get();

            long tripTime = cState.openedAt();
            if (tripTime == Long.MIN_VALUE) {
                return;
            }

            long pushedBackTime = (tripTime - TimeUnit.SECONDS.toNanos(ticksInSeconds));

            currentState.compareAndSet(cState, new CurrentState(cState.state(), pushedBackTime, new AtomicInteger()));
        }

        private boolean circuitClosed() {
            return currentState.get().state() == State.Closed;
        }

        private boolean accessible() {
            return switch (currentState.get().state()) {
                case Closed, HalfOpen -> true;
                case Open, Probing -> false;
            };
        }

        private boolean transitionState(State from, State to) {
            while (true) {
                CurrentState cState = currentState.get();

                if (cState.state() != from) {
                    return false;
                }

                long openedAt = (to == State.Open ? System.nanoTime() : cState.openedAt());

                if (currentState.compareAndSet(cState, new CurrentState(to, openedAt, new AtomicInteger()))) {
                    return true;
                }
            }
        }

        private void backOffExponentially(int retryCount) {
            try {
                long jitteredDelay = ThreadLocalRandom.current().nextLong(0,
                        Math.min(RETRY_JITTER_MAX_MILLIS, (RETRY_JITTER_MAX_MILLIS / 4) << retryCount));

                Thread.sleep(jitteredDelay);

            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }

    }

}
