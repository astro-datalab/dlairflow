# Licensed under a BSD-style 3-clause license - see LICENSE.md.
# -*- coding: utf-8 -*-
"""
dlairflow.postgresql
====================

Standard tasks for working with PostgreSQL that can be imported into a DAG.
"""
from .util import prepare_template_parameter
# _legacy_bash = False
try:
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:
    from airflow.operators.bash import BashOperator
    # _legacy_bash = True
_legacy_postgres = False
try:
    from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator as PostgresOperator
except ImportError:
    from airflow.providers.postgres.operators.postgres import PostgresOperator
    _legacy_postgres = True


def _connection_to_environment(connection):
    """Convert a database connection to environment variables.

    Parameters
    ----------
    connection : :class:`str`
        An Airflow database connection string.

    Returns
    -------
    :class:`dict`
        A dictionary suitable for passing to the ``env`` keyword on, *e.g.*
        :class:`~airflow.providers.standard.operators.bash.BashOperator`.
    """
    if connection.startswith('params.'):
        conn_name = connection
    else:
        conn_name = f'"{connection}"'
    env = {'PGUSER': f'{{{{ conn.get({conn_name}).login }}}}',
           'PGPASSWORD': f'{{{{ conn.get({conn_name}).password }}}}',
           'PGHOST': f'{{{{ conn.get({conn_name}).host }}}}',
           'PGDATABASE': f'{{{{ conn.get({conn_name}).schema }}}}'}
    return env


def _PostgresOperatorWrapper(**kwargs):
    """Handle different call signatures for PostgresOperator in different
    versions of Airflow.
    """
    if _legacy_postgres:
        kwargs['postgres_conn_id'] = kwargs['conn_id']
        del kwargs['conn_id']
    return PostgresOperator(**kwargs)


def pg_dump_schema(connection, schema, dump_dir):
    """Dump an entire database schema using :command:`pg_dump`.

    If any argument begins with the string ``params.`` it is treated
    as a runtime parameter and inserted into the bash template to be
    executed accordingly.

    Parameters
    ----------
    connection : :class:`str`
        An Airflow database connection string.
    schema : :class:`str`
        The name of the database schema.
    dump_dir : :class:`str`
        Place the dump file in this directory.

    Returns
    -------
    :class:`~airflow.providers.standard.operators.bash.BashOperator`
        A BashOperator that will execute :command:`pg_dump`.
    """
    pg_env = _connection_to_environment(connection)
    _schema = prepare_template_parameter(schema)
    _dump_dir = prepare_template_parameter(dump_dir)
    return BashOperator(task_id="pg_dump_schema",
                        bash_command=(f"[[ -f {_dump_dir}/{_schema}.dump ]] || " +
                                      f"pg_dump --schema={_schema} --format=c " +
                                      f"--file={_dump_dir}/{_schema}.dump"),
                        env=pg_env,
                        append_env=True,
                        do_xcom_push=False)


def pg_restore_schema(connection, schema, dump_dir):
    """Restore a database schema using :command:`pg_restore`.

    If any argument begins with the string ``params.`` it is treated
    as a runtime parameter and inserted into the bash template to be
    executed accordingly.

    Parameters
    ----------
    connection : :class:`str`
        An Airflow database connection string.
    schema : :class:`str`
        The name of the database schema.
    dump_dir : :class:`str`
        Find the dump file in this directory.

    Returns
    -------
    :class:`~airflow.providers.standard.operators.bash.BashOperator`
        A BashOperator that will execute :command:`pg_restore`.
    """
    pg_env = _connection_to_environment(connection)
    _schema = prepare_template_parameter(schema)
    _dump_dir = prepare_template_parameter(dump_dir)
    return BashOperator(task_id="pg_restore_schema",
                        bash_command=(f"[[ -f {_dump_dir}/{_schema}.dump ]] && " +
                                      f"pg_restore {_dump_dir}/{_schema}.dump"),
                        env=pg_env,
                        append_env=True,
                        do_xcom_push=False)


def q3c_index(connection, schema, table, ra='ra', dec='dec',
              tablespace=None):
    """Create a q3c index on ``schema.table``.

    If any argument begins with the string ``params.`` it is treated
    as a runtime parameter and inserted into the SQL template to be
    executed accordingly.

    Parameters
    ----------
    connection : :class:`str`
        An Airflow database connection string.
    schema : :class:`str`
        The name of the database schema.
    table : :class:`str`
        The name of the table in ``schema``.
    ra : :class:`str`, optional
        Name of the column containing Right Ascension, default 'ra'.
    dec : :class:`str`, optional
        Name of the column containing Declination, default 'dec'.
    tablespace : :class:`str`, optional
        Create the index in a specific tablespace if set.

    Returns
    -------
    :class:`~airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator`
        A task to create a q3c index.
    """
    _schema = prepare_template_parameter(schema)
    _table = prepare_template_parameter(table)
    _ra = prepare_template_parameter(ra)
    _dec = prepare_template_parameter(dec)
    _tablespace = prepare_template_parameter(tablespace)
    if tablespace:
        _ts = f" TABLESPACE {_tablespace}"
    else:
        _ts = ''
    sql_template = f"""--
-- Created by dlairflow.postgresql.q3c_index().
--
CREATE INDEX {_table}_q3c_ang2ipix
    ON {_schema}.{_table} (q3c_ang2ipix("{_ra}", "{_dec}"))
    WITH (fillfactor=100){_ts};
CLUSTER {_table}_q3c_ang2ipix ON {_schema}.{_table};
"""
    return _PostgresOperatorWrapper(sql=sql_template,
                                    conn_id=prepare_template_parameter(connection),
                                    task_id="q3c_index")


def index_columns(connection, schema, table, columns, tablespace=None):
    """Create "generic" indexes for a set of columns.

    If any argument begins with the string ``params.`` it is treated
    as a runtime parameter and inserted into the SQL template to be
    executed accordingly. *Exception*: the names associated with
    function indexes (see below) are treated as pure values.

    Parameters
    ----------
    connection : :class:`str`
        An Airflow database connection string.
    schema : :class:`str`
        The name of the database schema.
    table : :class:`str`
        The name of the table in ``schema``.
    columns : :class:`list`
        A list of columns to index. See below for the possible entries in
        the list of columns.
    tablespace : :class:`str`, optional
        Create the indexes in a specific tablespace if set.

    Returns
    -------
    :class:`~airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator`
        A task to create several indexes.

    Notes
    -----
    `columns` may be a list containing multiple types:

    * :class:`str`: create an index on one column.
    * :class:`tuple`: create an index on the set of columns in the tuple.
    * :class:`dict`: create a *function* index. The key is the name of the function
      and the value is the column that is the argument to the function.
    * Any other type in `columns` will be ignored.
    """
    _schema = prepare_template_parameter(schema)
    _table = prepare_template_parameter(table)
    _tablespace = prepare_template_parameter(tablespace)
    if tablespace:
        _ts = f" TABLESPACE {_tablespace}"
    else:
        _ts = ''
    sql_template = """--
-- Created by dlairflow.postgresql.index_columns().
--
"""
    for col in columns:
        if isinstance(col, str):
            _col = prepare_template_parameter(col)
            sql_template += f"""CREATE INDEX {_table}_{_col}_idx
    ON {_schema}.{_table} ("{_col}")
    WITH (fillfactor=100){_ts};
"""
        elif isinstance(col, dict):
            for key, value in col.items():
                _key = key.replace('.', '_')
                sql_template += f"""CREATE INDEX {_table}_{_key}_{value}_idx
    ON {_schema}.{_table} ({key}({value}))
    WITH (fillfactor=100){_ts};
"""
        elif isinstance(col, (list, tuple, set, frozenset)):
            _col = prepare_template_parameter(col)
            _colu = '_'.join(_col)
            _colc = '", "'.join(_col)
            sql_template += f"""CREATE INDEX {_table}_{_colu}_idx
    ON {_schema}.{_table} ("{_colc}")
    WITH (fillfactor=100){_ts};
"""
        else:
            sql_template += f"""-- Unknown type: {repr(type(col))}.
"""
    return _PostgresOperatorWrapper(sql=sql_template,
                                    conn_id=prepare_template_parameter(connection),
                                    task_id="index_columns")


def primary_key(connection, schema, primary_keys, tablespace=None):
    """Create a primary key on one or more tables in ``schema``.

    If any argument begins with the string ``params.`` it is treated
    as a runtime parameter and inserted into the SQL template to be
    executed accordingly.

    Parameters
    ----------
    connection : :class:`str`
        An Airflow database connection string.
    schema : :class:`str`
        The name of the database schema.
    primary_keys : :class:`dict`
        A dictionary containing the name of the table in ``schema`` mapped to the
        primary key column(s). See below for details.
    tablespace : :class:`str`, optional
        Create the indexes in a specific tablespace if set.

    Returns
    -------
    :class:`~airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator`
        A task to create a primary key.

    Notes
    -----
    ``primary_keys`` may be a :class:`dict` containing multiple types:

    * The key is the table name within ``schema``.
    * The value can be:

      - :class:`str`: create a primary key on one column.
      - :class:`tuple`: create a primary key on the set of columns in the tuple.
      - Any other type will be ignored.
    """
    _schema = prepare_template_parameter(schema)
    _tablespace = prepare_template_parameter(tablespace)
    if tablespace:
        _ts = f" USING INDEX TABLESPACE {_tablespace}"
    else:
        _ts = ''
    sql_template = """--
-- Created by dlairflow.postgresql.primary_key().
--
"""
    for table, columns in primary_keys.items():
        _table = prepare_template_parameter(table)
        _columns = prepare_template_parameter(columns)
        if isinstance(_columns, str):
            sql_template += f"""ALTER TABLE {_schema}.{_table} ADD PRIMARY KEY ("{_columns}")
    WITH (fillfactor=100){_ts};
"""
        elif isinstance(_columns, (list, tuple, set, frozenset)):
            _colc = '", "'.join(_columns)
            sql_template += f"""ALTER TABLE {_schema}.{_table} ADD PRIMARY KEY ("{_colc}")
    WITH (fillfactor=100){_ts};
"""
        else:
            sql_template += f"""-- Unknown type: {_table}: {repr(type(_columns))}.
"""
    return _PostgresOperatorWrapper(sql=sql_template,
                                    conn_id=prepare_template_parameter(connection),
                                    task_id="primary_key")


def truncate_table(connection, schema, table, restart=False, cascade=False):
    """Run ``TRUNCATE TABLE`` on one or more tables in `schema`.

    If any argument or entry in an argument begins with the string ``params.``
    it is treated as a runtime parameter and inserted into the SQL template to be
    executed accordingly. *Exception*: ``restart`` and ``cascade`` are treated as
    pure :class:`bool`.

    Parameters
    ----------
    connection : :class:`str`
        An Airflow database connection string.
    schema : :class:`str`
        The name of the database schema.
    table : :class:`str` or :class:`list`
        The table(s) to operate on.
    restart : :class:`bool`, optional
        If ``True``, any sequences associated with columns in the table(s) will
        be reset. The default is not to reset such sequences.
    cascade : :class:`bool`, optional
        If ``True``, the ``TRUNCATE`` command will also truncate tables connected
        by foreign key relationships. *This is extrememly dangerous!*

    Returns
    -------
    :class:`~airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator`
        A task to run a ``TRUNCATE TABLE`` command.
    """
    _schema = prepare_template_parameter(schema)
    _tables = prepare_template_parameter(table)
    if isinstance(_tables, str):
        _tables = [_tables]
    schema_tables = ", ".join([f"{_schema}.{_t}" for _t in _tables])
    sql_template = f"""--
-- Created by dlairflow.postgresql.truncate_table().
--
TRUNCATE TABLE
    {schema_tables}
    {{% if params._tt_restart -%}}RESTART{{%- else -%}}CONTINUE{{%- endif %}} IDENTITY
    {{% if params._tt_cascade -%}}CASCADE{{%- else -%}}RESTRICT{{%- endif %}};
"""
    return _PostgresOperatorWrapper(sql=sql_template,
                                    params={'_tt_restart': restart,
                                            '_tt_cascade': cascade},
                                    conn_id=prepare_template_parameter(connection),
                                    task_id="truncate_table")


def vacuum_analyze(connection, schema, table, full=False):
    """Run ``VACUUM`` and ``ANALYZE`` on one or more tables in `schema`.

    If any argument or entry in an argument begins with the string ``params.``
    it is treated as a runtime parameter and inserted into the SQL template to be
    executed accordingly. *Exception*: ``full`` is treated as a pure :class:`bool`.

    Parameters
    ----------
    connection : :class:`str`
        An Airflow database connection string.
    schema : :class:`str`
        The name of the database schema.
    table : :class:`str` or :class:`list`
        The table(s) to operate on.
    full : :class:`bool`, optional
        If ``True``, run ``VACUUM FULL``.

    Returns
    -------
    :class:`~airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator`
        A task to run a ``VACUUM`` command.

    Notes
    -----
    The returned :class:`~airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator`
    has ``autocommit=True`` set, which inhibits execution of SQL commands in a
    transaction block. Normally a transaction block is a good thing, but ``VACUUM``
    cannot be run in a transaction block.
    """
    _schema = prepare_template_parameter(schema)
    _tables = prepare_template_parameter(table)
    if isinstance(_tables, str):
        _tables = [_tables]
    sql_template = """--
-- Created by dlairflow.postgresql.vacuum_analyze().
--
"""
    for _t in _tables:
        sql_template += f"VACUUM {{% if params._va_full -%}}FULL{{%- endif %}} VERBOSE ANALYZE {_schema}.{_t};\n"
    return _PostgresOperatorWrapper(sql=sql_template,
                                    autocommit=True,
                                    params={'_va_full': full},
                                    conn_id=prepare_template_parameter(connection),
                                    task_id="vacuum_analyze")
