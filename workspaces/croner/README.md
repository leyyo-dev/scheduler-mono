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

 ░███████ ░██░████░███████ ░████████  ░███████ ░██░████
░██    ░██░███   ░██    ░██░██    ░██░██    ░██░███
░██       ░██    ░██    ░██░██    ░██░█████████░██
░██    ░██░██    ░██    ░██░██    ░██░██       ░██
 ░███████ ░██     ░███████ ░██    ░██ ░███████ ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 scheduler
🟩 cron
🟩 croner
🟩 experimental

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental, no stability promise yet.

# @leyyo/scheduler-croner

The croner timing provider of `@leyyo/scheduler`: jobs are timed in the process by croner, which
this package installs and re-exports. Patterns may have seconds (6 fields).

```ts
import { CronerProvider } from '@leyyo/scheduler-croner';
import { SchedulerRecords } from '@leyyo/scheduler-records';

SchedulerRecords.create().configure({ store: 'billing' }).attach(); // the runs, on a record store by name

CronerProvider.create()
  .croner({}) // croner's own options
  .scheduler({ maxConcurrency: 4 }) // the same for every provider
  .attach();
```

Time zone, overlap and naming are Leyyo's: the croner options for them are overridden and warned
about at start. croner calls back with the time of the call, so the provider reads the run croner planned (`nextRun()`) before each call and gives that as the time of the pattern.
