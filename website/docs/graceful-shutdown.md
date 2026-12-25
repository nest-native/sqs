# Graceful Shutdown

Call `app.enableShutdownHooks()`. In `beforeApplicationShutdown`, each consumer
stops receiving — waiting for the long poll in flight, at most its deadline,
and releasing what it returned with visibility 0 — releases the FIFO messages
waiting behind an earlier one of their group, then drains the messages in
flight, for at most `shutdown.drainTimeoutMs` (20 s), releases whatever is still
running (its `ctx.signal` aborts), and sends every pending delete. NestJS
finishes this phase in every module before any `onApplicationShutdown` runs, so
release the resources your handlers use there, not in `onModuleDestroy`.
`shutdown.abortReceive: true` aborts the long poll instead of waiting for it.

Give the process more time to stop than `drainTimeoutMs` plus the long poll: a
container killed earlier leaves its messages invisible until their visibility
timeout expires. With the defaults that is 20 s of draining and up to 20 s of long
poll, longer than the 30 s Kubernetes and Amazon ECS allow by default. Raise that
limit, lower `waitTimeSeconds`, or set `abortReceive`.
