# Drill 22 — Notification pipeline

## The ask

A notification must be sent exactly once. A crash between the business write and the send must not drop the notification and must not send it twice.

## The reality

### Happy path

Outbox writes the events as and when data records are inserted in the store. A call to `publishOutboxEntries` drains the outbox. Store restart does not resend the same notification twice.

### Corner cases

If outbox crashes when it is updating the swap file, in double-write commit, after the notifications are sent out or if it crashes while notifications are being sent then the listners/consumers will get duplicate events.

There is no mechanism to redeliver an event to consumers which could not process it for some reason.

There is no mechanism in place to handle a situation when disk runs out of space.

## Score

3.5 / 5
