"""Test-only: minimal supabase-py stand-in that executes against a real local Postgres via psql.

Each call runs as its own autocommit statement under `SET ROLE service_role`,
like a PostgREST request. Only the builder methods the pipeline uses are
implemented. PostgREST's own filter parsing is NOT exercised; this bridge
translates the same filter arguments into SQL itself.
"""
import json
import re
import subprocess
import threading
from types import SimpleNamespace

# Connection comes from the standard PGHOST / PGPORT / PGUSER / PGPASSWORD env vars.
PSQL = ['psql', '-X', '-q', '-At', '-v', 'ON_ERROR_STOP=1']


class BridgeError(Exception):
    def __init__(self, message, code=''):
        super().__init__(message)
        self.code = code
        self.message = message


def lit(value):
    if value is None:
        return 'NULL'
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, (list, dict)):
        value = json.dumps(value, ensure_ascii=False)
    return "'" + str(value).replace("'", "''") + "'"


def ident(name):
    assert re.fullmatch(r'[a-z_][a-z0-9_]*', name), name
    return '"%s"' % name


class PgDB:
    def __init__(self, dbname):
        self.dbname = dbname
        self.log = []
        self.lock = threading.Lock()
        self._retset = {}

    def run(self, sql):
        script = '\\set VERBOSITY verbose\nset role service_role;\n' + sql + ';\n'
        proc = subprocess.run(PSQL + ['-d', self.dbname], input=script,
                              capture_output=True, text=True)
        with self.lock:
            self.log.append(sql)
        if proc.returncode != 0:
            err = proc.stderr
            m = re.search(r'ERROR:\s+([0-9A-Z]{5}):\s+(.*)', err)
            raise BridgeError(m.group(2).strip() if m else err.strip(), m.group(1) if m else '')
        out = proc.stdout.strip()
        return json.loads(out) if out else None

    def table(self, name):
        return Query(self, name)

    def rpc(self, name, params):
        return Rpc(self, name, params)

    def returns_set(self, name):
        if name not in self._retset:
            proc = subprocess.run(PSQL + ['-d', self.dbname, '-c',
                "select bool_or(proretset) from pg_proc where proname=%s" % lit(name)],
                capture_output=True, text=True)
            self._retset[name] = proc.stdout.strip() == 't'
        return self._retset[name]


class Rpc:
    def __init__(self, db, name, params):
        self.db, self.name, self.params = db, name, params

    def execute(self):
        args = ', '.join('%s => %s' % (ident(k), lit(v)) for k, v in self.params.items())
        call = 'public.%s(%s)' % (ident(self.name), args)
        if self.db.returns_set(self.name):
            sql = "select coalesce(json_agg(x), '[]'::json) from %s x" % call
        else:
            sql = 'select to_json(%s)' % call
        return SimpleNamespace(data=self.db.run(sql))


def _or_term(term):
    neg = False
    col, _, rest = term.partition('.')
    op, _, val = rest.partition('.')
    if op == 'not':
        neg = True
        op, _, val = val.partition('.')
    if len(val) >= 2 and val[0] == val[-1] == '"':
        val = val[1:-1]
    c = ident(col)
    ops = {'eq': '=', 'neq': '<>', 'lt': '<', 'lte': '<=', 'gt': '>', 'gte': '>='}
    if op in ops:
        sql = '%s %s %s' % (c, ops[op], lit(val))
    elif op == 'like':
        sql = '%s LIKE %s' % (c, lit(val.replace('*', '%')))
    elif op == 'is' and val == 'null':
        sql = '%s IS NULL' % c
    else:
        raise ValueError('unsupported or_ term %r' % term)
    return 'NOT (%s)' % sql if neg else sql


def _split_top(expr):
    parts, depth, cur, quoted = [], 0, '', False
    for ch in expr:
        if ch == '"':
            quoted = not quoted
        if ch == '(' and not quoted:
            depth += 1
        if ch == ')' and not quoted:
            depth -= 1
        if ch == ',' and depth == 0 and not quoted:
            parts.append(cur)
            cur = ''
        else:
            cur += ch
    parts.append(cur)
    return [p.strip() for p in parts if p.strip()]


class Query:
    def __init__(self, db, table):
        self.db, self.tbl = db, table
        self.cols, self.where, self.order_by, self.lim, self.values = '*', [], None, None, None

    def select(self, cols='*'):
        self.cols = '*' if cols.strip() == '*' else ', '.join(ident(c.strip()) for c in cols.split(','))
        return self

    def update(self, values):
        self.values = values
        return self

    def _add(self, sql):
        self.where.append(sql)
        return self

    def eq(self, c, v): return self._add('%s = %s' % (ident(c), lit(v)))
    def neq(self, c, v): return self._add('%s <> %s' % (ident(c), lit(v)))
    def lt(self, c, v): return self._add('%s < %s' % (ident(c), lit(v)))
    def lte(self, c, v): return self._add('%s <= %s' % (ident(c), lit(v)))
    def gt(self, c, v): return self._add('%s > %s' % (ident(c), lit(v)))
    def gte(self, c, v): return self._add('%s >= %s' % (ident(c), lit(v)))

    def in_(self, c, values):
        values = list(values)
        return self._add('%s IN (%s)' % (ident(c), ', '.join(lit(v) for v in values)) if values else 'false')

    def is_(self, c, v):
        assert v is None, v
        return self._add('%s IS NULL' % ident(c))

    def or_(self, expr):
        return self._add('(' + ' OR '.join(_or_term(t) for t in _split_top(expr)) + ')')

    def order(self, c, desc=False):
        self.order_by = '%s %s' % (ident(c), 'DESC' if desc else 'ASC')
        return self

    def limit(self, n):
        self.lim = int(n)
        return self

    def execute(self):
        where = (' WHERE ' + ' AND '.join(self.where)) if self.where else ''
        table = 'public.' + ident(self.tbl)
        if self.values is not None:
            sets = ', '.join('%s = %s' % (ident(k), lit(v)) for k, v in self.values.items())
            sql = ("with u as (update %s set %s%s returning *) "
                   "select coalesce(json_agg(u), '[]'::json) from u") % (table, sets, where)
        else:
            sql = 'select %s from %s%s' % (self.cols, table, where)
            if self.order_by:
                sql += ' order by ' + self.order_by
            if self.lim is not None:
                sql += ' limit %d' % self.lim
            sql = "select coalesce(json_agg(q), '[]'::json) from (%s) q" % sql
        return SimpleNamespace(data=self.db.run(sql))
