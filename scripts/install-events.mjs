// Renders sql/install.sql with events=true into one file that needs no psql and no transaction of its own.
import { readFileSync, writeFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const source = fileURLToPath(new URL('../sql/install.sql', import.meta.url))
export const target = fileURLToPath(new URL('../sql/install-events.sql', import.meta.url))

const header = `-- Generated from sql/install.sql by "npm run build:sql"; do not edit.
-- The events-only schema. Run it once as the owner, inside a transaction, with any client.
`
// The rest of the caller's transaction must not run with the installer's settings.
const save = `SELECT set_config('tammarpg.search_path',current_setting('search_path'),true),
    set_config('tammarpg.timezone',current_setting('TimeZone'),true);`
const restore = `SELECT set_config('search_path',current_setting('tammarpg.search_path'),true),
    set_config('TimeZone',current_setting('tammarpg.timezone'),true);`

export function render(events = true) {
  const vars = new Map([['events', String(events)]])
  const include = path => {
    const active = [true]
    const out = []
    for (const line of readFileSync(path, 'utf8').trimEnd().split('\n')) {
      const [command, name, value] = line.trim().split(/\s+/)
      if (command === '\\if') {
        const defined = name.match(/^:\{\?(\w+)\}$/)
        active.push(active.at(-1) && (defined ? vars.has(defined[1]) : vars.get(name.slice(1)) === 'true'))
      } else if (command === '\\else') active.push(!active.pop() && active.at(-1))
      else if (command === '\\endif') active.pop()
      else if (!active.at(-1)) continue
      else if (command === '\\set') vars.set(name, value)
      else if (command === '\\ir') out.push(include(resolve(dirname(path), name)))
      else if (command.startsWith('\\')) throw new Error(`Unsupported psql command in ${path}: ${line}`)
      else if (path === source && line === 'BEGIN;') out.push(save)
      else if (path === source && line === 'COMMIT;') out.push(restore)
      else out.push(line)
    }
    return out.join('\n')
  }
  const body = include(source)
  return header + body.slice(body.indexOf(save)) + '\n'
}

if (process.argv[1] === fileURLToPath(import.meta.url)) writeFileSync(target, render())
