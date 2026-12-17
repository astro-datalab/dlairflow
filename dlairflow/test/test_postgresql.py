# Licensed under a BSD-style 3-clause license - see LICENSE.md.
# -*- coding: utf-8 -*-
"""Test dlairflow.postgresql.
"""
import os
import pytest
from importlib import import_module
from ..util import prepare_template_parameter


class MockConnection(object):
    """Convert a string into an object with attributes.
    """
    def __init__(self, connection):
        foo = connection.split(',')
        self.login = foo[0]
        self.password = foo[1]
        self.host = foo[2]
        self.schema = foo[3]
        return


def mock_connection(connection):
    """Used to monkeypatch get_connection() methods.
    """
    conn = MockConnection(connection)
    return conn


@pytest.fixture(scope="function")
def temporary_airflow_home(tmp_path_factory):
    """Avoid creating ``${HOME}/airflow`` during tests.
    """
    os.environ['AIRFLOW__CORE__UNIT_TEST_MODE'] = 'True'
    airflow_home = tmp_path_factory.mktemp("airflow_home")
    os.environ['AIRFLOW_HOME'] = str(airflow_home)
    yield airflow_home
    #
    # Clean up as module exists.
    #
    del os.environ['AIRFLOW__CORE__UNIT_TEST_MODE']
    del os.environ['AIRFLOW_HOME']


def test__PostgresOperatorWrapper(monkeypatch):
    """Test translation of PostgresOperator keyword arguments.
    """
    #
    # Import inside the function to avoid creating $HOME/airflow.
    #
    p = import_module('..postgresql', package='dlairflow.test')

    def return_kwargs(**kwargs):
        return kwargs

    monkeypatch.setattr(p, '_legacy_postgres', True)
    monkeypatch.setattr(p, 'PostgresOperator', return_kwargs)

    kw = p._PostgresOperatorWrapper(conn_id='foo')
    assert 'postgres_conn_id' in kw
    assert kw['postgres_conn_id'] == 'foo'


@pytest.mark.parametrize('task_function,connection,schema,dump_dir',
                         [('pg_dump_schema', 'connection_name',
                           'schema_name', 'dump_dir'),
                          ('pg_dump_schema', 'params.connection_name',
                           'params.schema_name', 'params.dump_dir'),
                          ('pg_restore_schema', 'connection_name',
                           'schema_name', 'dump_dir'),
                          ('pg_restore_schema', 'params.connection_name',
                           'params.schema_name', 'params.dump_dir')])
def test_pg_dump_schema(temporary_airflow_home, task_function, connection, schema, dump_dir):
    """Test pg_dump and pg_restore tasks in various combinations.
    """
    #
    # Import inside the function to avoid creating $HOME/airflow.
    #
    try:
        from airflow.providers.standard.operators.bash import BashOperator
    except ImportError:
        from airflow.operators.bash import BashOperator

    p = import_module('..postgresql', package='dlairflow.test')

    tf = p.__dict__[task_function]
    test_operator = tf(connection, schema, dump_dir)
    assert isinstance(test_operator, BashOperator)
    if connection.startswith('params.'):
        assert test_operator.env['PGHOST'] == '{{ conn.get(params.connection_name).host }}'
    else:
        assert test_operator.env['PGHOST'] == '{{ conn.get("connection_name").host }}'
    if task_function.startswith('pg_dump'):
        if schema.startswith('params.'):
            bash_snippet = 'pg_dump --schema={{ params.schema_name }} --format=c'
        else:
            bash_snippet = 'pg_dump --schema=schema_name --format=c'
    else:
        if schema.startswith('params.'):
            bash_snippet = 'pg_restore {{ params.dump_dir }}/{{ params.schema_name }}.dump'
        else:
            bash_snippet = 'pg_restore dump_dir/schema_name.dump'
    assert bash_snippet in test_operator.bash_command


@pytest.mark.parametrize('schema,table,ra,dec,tablespace',
                         [('q3c_schema', 'q3c_table', 'target_ra', 'target_dec', None),
                          ('params.q3c_schema', 'params.q3c_table', 'params.ra', 'params.dec', None),
                          ('q3c_schema', 'q3c_table', 'ra', 'dec', 'data3'),
                          ('q3c_schema', 'q3c_table', 'ra', 'dec', 'params.index_tablespace')])
def test_q3c_index(temporary_airflow_home, schema, table, ra, dec, tablespace):
    """Test the q3c_index function.
    """
    #
    # Import inside the function to avoid creating $HOME/airflow.
    #
    try:
        from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator as PostgresOperator
    except ImportError:
        from airflow.providers.postgres.operators.postgres import PostgresOperator

    p = import_module('..postgresql', package='dlairflow.test')
    function_name = 'q3c_index'
    sql_header = f"""--
-- Created by dlairflow.postgresql.{function_name}().
--"""
    tf = p.__dict__[function_name]
    test_operator = tf("params.db_connection", schema, table, ra=ra, dec=dec,
                       tablespace=tablespace)
    assert isinstance(test_operator, PostgresOperator)
    assert test_operator.task_id == function_name
    _ra = prepare_template_parameter(ra)
    _dec = prepare_template_parameter(dec)
    _tablespace = prepare_template_parameter(tablespace)
    if tablespace:
        _ts = f" TABLESPACE {_tablespace}"
    else:
        _ts = ''
    if table == 'q3c_table':
        expected_render = sql_header + f"""
CREATE INDEX q3c_table_q3c_ang2ipix
    ON q3c_schema.q3c_table (q3c_ang2ipix("{_ra}", "{_dec}"))
    WITH (fillfactor=100){_ts};
CLUSTER q3c_table_q3c_ang2ipix ON q3c_schema.q3c_table;
"""
    else:
        expected_render = sql_header + f"""
CREATE INDEX {{{{ params.q3c_table }}}}_q3c_ang2ipix
    ON {{{{ params.q3c_schema }}}}.{{{{ params.q3c_table }}}} (q3c_ang2ipix("{_ra}", "{_dec}"))
    WITH (fillfactor=100){_ts};
CLUSTER {{{{ params.q3c_table }}}}_q3c_ang2ipix ON {{{{ params.q3c_schema }}}}.{{{{ params.q3c_table }}}};
"""
    assert test_operator.sql == expected_render


@pytest.mark.parametrize('schema,table,tablespace', [('ic_schema', 'ic_table', None),
                                                     ('params.schema', 'params.table', None),
                                                     ('ic_schema', 'ic_table', 'data3'),
                                                     ('params.schema', 'params.table', 'params.index_tablespace')])
def test_index_columns(temporary_airflow_home, schema, table, tablespace):
    """Test the index_columns function.
    """
    #
    # Import inside the function to avoid creating $HOME/airflow.
    #
    try:
        from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator as PostgresOperator
    except ImportError:
        from airflow.providers.postgres.operators.postgres import PostgresOperator

    p = import_module('..postgresql', package='dlairflow.test')
    _tablespace = prepare_template_parameter(tablespace)
    function_name = 'index_columns'
#     sql_header = f"""--
# -- Created by dlairflow.postgresql.{function_name}().
# --"""
    tf = p.__dict__[function_name]
    test_operator = tf("params.db_connection", schema, table,
                       columns=['ra', 'params.dec',
                                ('id', 'survey', 'program'),
                                12345,
                                {'test_schema.uint64': 'specobjid'}],
                       tablespace=tablespace)
    assert isinstance(test_operator, PostgresOperator)
    assert test_operator.task_id == function_name
    expected_render = list()
    if table == 'ic_table':
        expected_render.append("""CREATE INDEX ic_table_{{ params.dec }}_idx
    ON ic_schema.ic_table ("{{ params.dec }}")""")
        expected_render.append("""CREATE INDEX ic_table_id_survey_program_idx
    ON ic_schema.ic_table ("id", "survey", "program")""")
        expected_render.append("""CREATE INDEX ic_table_test_schema_uint64_specobjid_idx
    ON ic_schema.ic_table (test_schema.uint64(specobjid))""")
        expected_render.append("""-- Unknown type: <class 'int'>.""")
    if table == 'params.table':
        expected_render.append("""CREATE INDEX {{ params.table }}_ra_idx
    ON {{ params.schema }}.{{ params.table }} ("ra")""")
    if tablespace:
        expected_render.append(f'WITH (fillfactor=100) TABLESPACE {_tablespace};')
    assert all([e in test_operator.sql for e in expected_render])
    # for e in expected_render:
    #     assert e in test_operator.sql


@pytest.mark.parametrize('schema,keys,tablespace',
                         [('schema1', {'table1': 'pk1', 'table2': ('pk2', 'pk3')}, None),
                          ('params.schema1', {'params.table1': 'params.pk1', 'table2': 'pk2'}, None),
                          ('schema1', {'table1': 'pk1'}, 'data3'),
                          ('schema1', {'table1': 'pk1'}, 'params.data3'),
                          ('schema1', {'table1': None}, None)])
def test_primary_key(temporary_airflow_home, schema, keys, tablespace):
    """Test the primary_key function.
    """
    #
    # Import inside the function to avoid creating $HOME/airflow.
    #
    try:
        from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator as PostgresOperator
    except ImportError:
        from airflow.providers.postgres.operators.postgres import PostgresOperator

    p = import_module('..postgresql', package='dlairflow.test')
    _tablespace = prepare_template_parameter(tablespace)
    # if tablespace:
    #     _ts = f" TABLESPACE {_tablespace}"
    # else:
    #     _ts = ''
    function_name = 'primary_key'
#     sql_header = f"""--
# -- Created by dlairflow.postgresql.{function_name}().
# --"""
    tf = p.__dict__[function_name]
    test_operator = tf("params.db_connection", schema, keys,
                       tablespace=tablespace)
    assert isinstance(test_operator, PostgresOperator)
    assert test_operator.task_id == function_name
    expected_render = list()
    if 'table1' in keys:
        if keys['table1']:
            expected_render.append('ALTER TABLE schema1.table1 ADD PRIMARY KEY ("pk1")')
        else:
            expected_render.append("-- Unknown type: table1: <class 'NoneType'>")
    if 'table2' in keys and isinstance(keys['table2'], tuple):
        expected_render.append('ALTER TABLE schema1.table2 ADD PRIMARY KEY ("pk2", "pk3")')
    if 'params.table1' in keys:
        expected_render.append('ALTER TABLE {{ params.schema1 }}.{{ params.table1 }} ' +
                               'ADD PRIMARY KEY ("{{ params.pk1 }}")')
    if tablespace:
        expected_render.append(f'WITH (fillfactor=100) USING INDEX TABLESPACE {_tablespace};')
    assert all([e in test_operator.sql for e in expected_render])
    # for e in expected_render:
    #     assert e in test_operator.sql


@pytest.mark.parametrize('schema,tables,restart,cascade', [('schema1', 'table1', False, False),
                                                           ('params.schema1', 'params.table1', False, False),
                                                           ('schema1', ['table1', 'params.table2'], True, False)])
def test_truncate_table(temporary_airflow_home, schema, tables, restart, cascade):
    """Test the truncate_table function.
    """
    #
    # Import inside the function to avoid creating $HOME/airflow.
    #
    try:
        from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator as PostgresOperator
    except ImportError:
        from airflow.providers.postgres.operators.postgres import PostgresOperator

    p = import_module('..postgresql', package='dlairflow.test')
    function_name = 'truncate_table'
    sql_header = f"""--
-- Created by dlairflow.postgresql.{function_name}().
--"""
    tf = p.__dict__[function_name]
    if tables:
        test_operator = tf("params.db_connection", schema, tables,
                           restart=restart, cascade=cascade)
        assert isinstance(test_operator, PostgresOperator)
        assert test_operator.task_id == function_name
    sql_footer = """
    {% if params._tt_restart -%}RESTART{%- else -%}CONTINUE{%- endif %} IDENTITY
    {% if params._tt_cascade -%}CASCADE{%- else -%}RESTRICT{%- endif %};
"""
    if tables == 'table1':
        expected_render = (sql_header + """
TRUNCATE TABLE
    schema1.table1""" + sql_footer)
    elif tables == 'params.table1':
        expected_render = (sql_header + """
TRUNCATE TABLE
    {{ params.schema1 }}.{{ params.table1 }}""" + sql_footer)
    else:
        expected_render = (sql_header + """
TRUNCATE TABLE
    schema1.table1, schema1.{{ params.table2 }}""" + sql_footer)
    assert test_operator.sql == expected_render


@pytest.mark.parametrize('schema,tables,full', [('schema1', 'table1', False),
                                                ('params.schema1', 'params.table1', False),
                                                ('schema1', ['table1', 'params.table2'], True)])
def test_vacuum_analyze(temporary_airflow_home, schema, tables, full):
    """Test the vacuum_analyze function.
    """
    #
    # Import inside the function to avoid creating $HOME/airflow.
    #
    try:
        from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator as PostgresOperator
    except ImportError:
        from airflow.providers.postgres.operators.postgres import PostgresOperator

    p = import_module('..postgresql', package='dlairflow.test')
    function_name = 'vacuum_analyze'
    sql_header = f"""--
-- Created by dlairflow.postgresql.{function_name}().
--"""
    tf = p.__dict__[function_name]
    test_operator = tf("params.db_connection", schema, tables, full=full)
    assert isinstance(test_operator, PostgresOperator)
    assert test_operator.task_id == function_name
    if tables == 'table1':
        expected_render = sql_header + """
VACUUM {% if params._va_full -%}FULL{%- endif %} VERBOSE ANALYZE schema1.table1;
"""
    elif tables == 'params.table1':
        expected_render = sql_header + """
VACUUM {% if params._va_full -%}FULL{%- endif %} VERBOSE ANALYZE {{ params.schema1 }}.{{ params.table1 }};
"""
    else:
        expected_render = sql_header + """
VACUUM {% if params._va_full -%}FULL{%- endif %} VERBOSE ANALYZE schema1.table1;
VACUUM {% if params._va_full -%}FULL{%- endif %} VERBOSE ANALYZE schema1.{{ params.table2 }};
"""
    assert test_operator.sql == expected_render
