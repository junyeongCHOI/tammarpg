import pg from 'pg';

// Keep frame IDs lossless even if the application globally converts BIGINT to Number.
const frameId = (value: string) => value;
const TIMESTAMPTZ = pg.types.builtins.TIMESTAMPTZ;
const timestamp = pg.types.getTypeParser(TIMESTAMPTZ, 'text');

function parseTime(value: string): Date {
  // Leave BC, expanded years, non-UTC offsets and custom DateStyle to pg.
  if (value[0] !== '0' && value[4] === '-' && value[10] === ' ' && value.endsWith('+00')) {
    const ms = Date.parse(value);
    if (Number.isFinite(ms)) return new Date(ms);
  }
  return timestamp(value);
}

export const turnTypes: pg.CustomTypesConfig = {
  getTypeParser(oid, format) {
    if (oid === pg.types.builtins.INT8 && format === 'text') return frameId;
    if (oid === TIMESTAMPTZ && format === 'text') return parseTime;
    return pg.types.getTypeParser(oid, format);
  },
};
