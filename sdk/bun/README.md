# tammarpg · PostgreSQL job queue for Bun

Run background jobs on Bun with the same [TypeScript API](../../README.md#run-workers-across-queues)
as Node.js. Bun uses its built-in SHA-256 implementation. Use a Bun release with Zstandard support
in `node:zlib`. Tested on Bun 1.4.5.

```sh
bun add git+https://github.com/junyeongCHOI/tammarpg.git#v1.8.0
```

The SDK runs directly from source. If your project enables
`noUncheckedIndexedAccess`, generate the SDK's type declarations after each
Git install so TypeScript checks your code against the public API.

```sh
bunx --bun -p typescript@5.9.3 tsc -p node_modules/tammarpg/tsconfig.json --emitDeclarationOnly
```

Set `PGHOST`, `PGPORT`, `PGUSER` and `PGDATABASE` for a writable PostgreSQL 15+
database. For a fresh database, run the setup once as its owner.

```sh
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/install.sql
psql -X -c 'INSERT INTO tammarpg.lane (lane_id) VALUES (42)'
```

Save this as `demo.ts` and run `bun run demo.ts`.

```ts
import { Queue, uuidv7 } from 'tammarpg'

const queue = new Queue()
try {
  await queue.createConsumerGroup(42, 'workers', { filters: ['text.*'] })
  await queue.publishEvent(42, {
    eventId: uuidv7(),
    type: 'text.input',
    payload: Buffer.from('hello')
  }, 60_000)

  await queue.processEvents(42, 'workers', event => {
    console.log(event.payload.toString())
  })
} finally {
  await queue.close()
}
```

Use `publishEvents` to commit up to 1,000 events together. Concurrent calls to
`publishEvent` are batched automatically. Reuse the same event ID and contents
when retrying a publish. See [operations](../../README.md#operations) for
permissions and periodic maintenance.

Topics, subscriptions, prefix limits and required consumers use the same calls
as on Node.js: `topic`, `createSubscription`, `setTopicLimit`, `pauseTopic` and
the `required` field of an event. See [topics and required consumers](../../README.md#topics-and-required-consumers).

To run consumer groups on `Bun.sql`, including inside your own transactions, import `EventQueue`
from `tammarpg/event-queue`. It loads neither `pg` nor a second pool. See
[use your application's connections](../../README.md#use-your-applications-connections).
