<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
                    ░██                        ░██          ░██
                    ░██                        ░██          ░██
 ░███████  ░███████ ░████████  ░███████  ░████████░██    ░██░██ ░███████ ░██░████
░██       ░██    ░██░██    ░██░██    ░██░██    ░██░██    ░██░██░██    ░██░███
 ░███████ ░██       ░██    ░██░█████████░██    ░██░██    ░██░██░█████████░██
       ░██░██    ░██░██    ░██░██       ░██   ░███░██   ░███░██░██       ░██
 ░███████  ░███████ ░██    ░██ ░███████  ░█████░██ ░█████░██░██ ░███████ ░██

                           ░██
                           ░██
░████████  ░███████  ░████████ ░███████
░██    ░██░██    ░██░██    ░██░██    ░██
░██    ░██░██    ░██░██    ░██░█████████
░██    ░██░██    ░██░██   ░███░██
░██    ░██ ░███████  ░█████░██ ░███████

 ░███████ ░██░████░███████ ░████████
░██    ░██░███   ░██    ░██░██    ░██
░██       ░██    ░██    ░██░██    ░██
░██    ░██░██    ░██    ░██░██    ░██
 ░███████ ░██     ░███████ ░██    ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 scheduler
🟩 cron
🟩 node-cron
🟩 experimental

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental, no stability promise yet.

# @leyyo/scheduler-node-cron

The node-cron timing provider of `@leyyo/scheduler`: jobs are timed in the process by node-cron, which
this package installs and re-exports. Patterns may have seconds (6 fields).

```ts
import { NodeCronProvider } from '@leyyo/scheduler-node-cron';
import { SchedulerRecords } from '@leyyo/scheduler-records';

SchedulerRecords.create().configure({ store: 'billing' }).attach(); // the runs, on a record store by name

NodeCronProvider.create()
  .nodeCron({}) // node-cron's own options
  .scheduler({ maxConcurrency: 4 }) // the same for every provider
  .attach();
```

Time zone, overlap and naming are Leyyo's: the node-cron options for them are overridden and warned
about at start. node-cron gives the time of the pattern as `context.date`. Its own logs go to the Leyyo logger.
