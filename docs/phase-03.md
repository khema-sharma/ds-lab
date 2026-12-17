# Phase 03

## Synchronization with the store

The `AppendOnlyLogStore` allows clients to synchronize other parts of their system with the changes happening in the store. The store captures change events, as and when they occur, and allows clients to publish them to the registered listeners.

>>Note:
>>
>> The store, in its current shape, captures the insert events alone.

## Components

The `AppendOnlyLogStore` maintains a separate logical record for every data record that gets inserted into the store. This logical record represents the inserted-data logically. All such logical records which are not yet published to registered listeners are maintained in an outbox store.

In this current form, newly inserted records are not published automatically. A client must call `AppendOnlyLogStore.publishOutboxEntries` method explicitly to publish all unpublished logical records, if any.

### AppendOnlyLogStore

The `AppendOnlyLogStore` acts as a facade for all the data synchronization related activities. The following snippet shows how a client can hook listeners and publish the changes to those listeners.

```java
AppendOnlyLogStore store = new AppendOnlyLogStore();

store.registerOutboxListener(event -> {
    if (event instanceof LogStoreInsertEvent) {
        LogStoreInsertEvent insertEvent = (LogStoreInsertEvent) event;

        String key = insertEvent.key();
        String value = insertedEvent.value();

        // Logic to synchronize other parts of the system 
    }
    return null;
});

// At some point in the client application lifecycle
store.publishOutboxEntries();

```

For doing the actual work the store delegates all the calls to another object, namely `OutboxStore`.

### OutboxStore

The `OutboxStore` object provides reliability to the data synchronization functions.

#### Supported functions

| | |
| - | - |
| Exactly once | Events are published exactly once. |
| Survive restarts | Unpublished events survive and newly generated events are reconsiled when store restarts due to a crash. |

### Unhandled edge cases

Though the store provides relability to the data synchronization functions, there are certain edge cases where it breaks.

#### Duplicate publishes

If the store crashes while it was publishing events to the registered listeners then those listeners which had already received the events will get them again when the store restarts.

#### Unhandled resource limits

If the files which back these stores run out of space then there is no mechanism in place to safely partition the records across multiple devices.

## Limitations

Data synchronizarion functionality provided by the store is minimalistic. Following table lists some of its limitaions.

| | |
| - | - |
| Online consumers | Consumers or listeners must be online in order to receive events and they must be running locally, in the same JVM process. |
| Explicit publishing | Outbox entries are not published automatically |

## Subscription vs building from scratch

An ideal data synchronization feature provdes following functions:

* Allow clients to be offline and still get the missed events when they come back
* Allow clients to consume events at their own pace and not block the server due to slow consumtion rate
* Provide exactly once delivery guarantee so that no event is processed twice etc.

All these points indicate that usually a full blown messaging broker or an event streaming platforms are required to implement a reliable data synchronization feature. A subscription or a licensed software proves to be better option than building such system from scratch.

## What changes at 10x load

With higher load the `OutboxStore` would run out of memory earlier if the outbox does not get drained quickly. It also increases outbox store size which would indirectly impact the performance of the store itself.

Following changes would handle 10x load to some extent:

* Drain the outbox periodically, so that client does not get a chance to load the system
* Partition the outbox so that load of publishing the events gets distributed

No matter what the case, there will always be an uppeer limit. Notification systems like these usually demand a messaging or a streaming broker in the middle, which is the reight direction to move.
