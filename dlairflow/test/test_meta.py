# Licensed under a BSD-style 3-clause license - see LICENSE.md.
# -*- coding: utf-8 -*-
"""Test dlairflow.meta.
"""
import os
import pytest
from unittest.mock import MagicMock
from importlib import import_module
from importlib.resources import files
from .test_postgresql import MockConnection, temporary_airflow_home  # noqa: F401
has_felis = True
try:
    from felis import Schema, Table, Column
    from pydantic import ValidationError
except ImportError:
    has_felis = False


class MockCursor(object):
    """Simulate a database cursor object.
    """
    def __init__(self, hook):
        self.hook = hook
        self.last_query = None
        self.last_parameters = None
        return

    def execute(self, query, parameters):
        """Simulate executing a query.
        """
        self.last_query = query
        self.last_parameters = parameters
        return

    def fetchall(self):
        """Simulate returning rows.
        """
        if 'information_schema.schemata' in self.last_query:
            if self.last_parameters[0] == 'no_such_schema':
                return []
            else:
                return [(self.hook.schema, self.last_parameters[0], 'owner'),]
        elif 'information_schema.tables' in self.last_query:
            if 'table_name = %s' in self.last_query:
                if self.last_parameters[1] == 'no_such_table':
                    return []
                else:
                    return [(self.hook.schema, self.last_parameters[0], self.last_parameters[1], 'BASE TABLE'),]
            else:
                if self.last_parameters[0] == 'has_no_tables':
                    return []
                else:
                    return [(self.hook.schema, self.last_parameters[0], 'name1', 'BASE TABLE'),
                            (self.hook.schema, self.last_parameters[0], 'name2', 'BASE TABLE'),
                            (self.hook.schema, self.last_parameters[0], 'name3', 'BASE TABLE')]
        elif 'information_schema.columns' in self.last_query:
            if 'column_name = %s' in self.last_query:
                if self.last_parameters[2] == 'no_such_column':
                    return []
                elif self.last_parameters[2] == 'unknown_type':
                    return [(self.hook.schema, self.last_parameters[0],
                            self.last_parameters[1], self.last_parameters[2], 'ARRAY'),]
                else:
                    return [(self.hook.schema, self.last_parameters[0],
                            self.last_parameters[1], self.last_parameters[2], 'real'),]
            else:
                if self.last_parameters[1] == 'has_no_columns':
                    return []
                else:
                    return [(self.hook.schema, self.last_parameters[0],
                             self.last_parameters[1], 'name1', 'bigint'),
                            (self.hook.schema, self.last_parameters[0],
                             self.last_parameters[1], 'name2', 'integer'),
                            (self.hook.schema, self.last_parameters[0],
                             self.last_parameters[1], 'name3', 'real')]
        else:
            pass

    @property
    def description(self):
        """Column names, etc. associated with the last query.
        """
        if 'information_schema.schemata' in self.last_query:
            return [('catalog_name',), ('schema_name',), ('schema_owner',)]
        elif 'information_schema.tables' in self.last_query:
            return [('table_catalog',), ('table_schema',), ('table_name',), ('table_type',)]
        else:
            # information_schema.columns
            return [('table_catalog',), ('table_schema',), ('table_name',), ('column_name',), ('data_type',)]


class MockConn(object):
    """Simulate a database connection object.
    """

    def __init__(self, hook):
        self.hook = hook
        self.closed = False

    def cursor(self):
        """Return a mock cursor object.
        """
        return MockCursor(self.hook)

    def close(self):
        """Simulate closing.
        """
        self.closed = True
        return


class MockHook(MockConnection):
    """Simulate a PostgresHook object.
    """
    _conn = None

    def get_conn(self):
        """Return a connection object, which is only used to get a cursor object.
        """
        self._conn = MockConn(self)
        return self._conn


@pytest.fixture(scope="function")
def temporary_felis_file(tmp_path_factory):
    """Create a temporary felis file.
    """
    data = """name: name1
description: "This is a test."
"@id": name1

tables:
    - name: name2
      description: "name2 in name1"
      "@id": name1.name2
      columns:
          - name: id1
            datatype: "long"
            description: "Unique identifier"
            "@id": name1.name2.id1
          - name: name3
            datatype: "float"
            description: "Real data"
            "@id": name1.name2.name3
    - name: table2
      description: "table2 in name1"
      "@id": name1.table2
      columns:
          - name: id2
            datatype: long
            description: "Unique identifier"
            "@id": name1.table2.id2
          - name: data2
            datatype: double
            description: "Double data"
            "@id": name1.table2.data2
"""
    filename = tmp_path_factory.mktemp('felis') / 'felis.yaml'
    with open(filename, 'w') as FELIS:
        FELIS.write(data)
    yield filename
    filename.unlink(missing_ok=True)


@pytest.fixture(scope="function")
def temporary_felis_file_invalid(tmp_path_factory):
    """Create a temporary felis that is invalid.
    """
    data = """name: name1
description: "This is a test."
"@id": name1

tables:
    - name: name2
      description: "name2 in name1"
      "@id": name1.name2
      columns:
          - name: id1
            datatype: random
            description: "Unique identifier"
            "@id": name1.name2.id1
          - name: name3
            datatype: stuff
            description: "Real data"
            "@id": name1.name2.name3
    - name: table2
      description: "table2 in name1"
      "@id": name1.table2
      columns:
          - name: id2
            datatype: foo
            description: "Unique identifier"
            "@id": name1.table2.id2
          - name: data2
            datatype: bar
            description: "Double data"
            "@id": name1.table2.data2
"""
    filename = tmp_path_factory.mktemp('felis') / 'felis_invalid.yaml'
    with open(filename, 'w') as FELIS:
        FELIS.write(data)
    yield filename
    filename.unlink(missing_ok=True)


@pytest.fixture(scope="function")
def temporary_felis_file_empty_schema(tmp_path_factory):
    """Create a temporary felis file with no tables.
    """
    data = """name: name1
description: "This is a test."
"@id": name1
tables: []
"""
    filename = tmp_path_factory.mktemp('felis') / 'felis_empty_schema.yaml'
    with open(filename, 'w') as FELIS:
        FELIS.write(data)
    yield filename
    filename.unlink(missing_ok=True)


@pytest.fixture(scope="function")
def temporary_felis_file_no_columns(tmp_path_factory):
    """Create a temporary felis file with a table that has no columns.
    """
    data = """name: name1
description: "This is a test."
"@id": name1
tables:
    - name: name2
      description: "name2 in name1"
      "@id": name1.name2
      columns: []
"""
    filename = tmp_path_factory.mktemp('felis') / 'felis_no_columns.yaml'
    with open(filename, 'w') as FELIS:
        FELIS.write(data)
    yield filename
    filename.unlink(missing_ok=True)


@pytest.fixture
def mock_postgres(monkeypatch):
    """Configure a mock class to intercept database calls.
    """
    monkeypatch.setattr('dlairflow.meta.PostgresHook', MockHook)


@pytest.mark.parametrize('task_function,filename', [('fitsverify', 'filename.fits'),
                                                    ('fitsverify', ('task_name', 'filename_key'))])
def test_fitsverify(temporary_airflow_home, task_function, filename):  # noqa: F811
    """Test the fitsverify task.
    """
    #
    # Import inside the function to avoid creating $HOME/airflow.
    #
    try:
        from airflow.providers.standard.operators.bash import BashOperator
    except ImportError:
        from airflow.operators.bash import BashOperator

    p = import_module('..meta', package='dlairflow.test')

    tf = p.__dict__[task_function]
    test_operator = tf(filename)

    assert isinstance(test_operator, BashOperator)
    if isinstance(filename, tuple):
        assert test_operator.bash_command == ("fitsverify -l {{ ti.xcom_pull(task_ids='task_name', " +
                                              "key='filename_key') }}")
    else:
        assert test_operator.params['filename'] == filename


@pytest.mark.parametrize('test_source,item', [('felis.yaml', 'name1'),
                                              ('felis.yaml', 'name1.no_such_table'),
                                              ('felis.yaml', 'name1.name2'),
                                              ('felis.yaml', 'name1.name2.no_such_column'),
                                              ('felis.yaml', 'name1.name2.name3'),
                                              ('felis.yaml', 'name1.name2.name3.name4'),
                                              ('felis_empty_schema.yaml', 'name1.name2'),
                                              ('felis_no_columns.yaml', 'name1.name2'),
                                              ('login,password,host,database', 'no_such_schema'),
                                              ('login,password,host,database', 'name1'),
                                              ('login,password,host,database', 'has_no_tables'),
                                              ('login,password,host,database', 'name1.no_such_table'),
                                              ('login,password,host,database', 'name1.name2'),
                                              ('login,password,host,database', 'name1.has_no_columns'),
                                              ('login,password,host,database', 'name1.name2.no_such_column'),
                                              ('login,password,host,database', 'name1.name2.unknown_type'),
                                              ('login,password,host,database', 'name1.name2.name3'),])
def test_get(temporary_airflow_home, temporary_felis_file,  # noqa: F811
             temporary_felis_file_empty_schema, temporary_felis_file_no_columns,
             mock_postgres, test_source, item):
    """Test the get function.
    """
    #
    # Import inside the function to avoid creating $HOME/airflow.
    #
    # try:
    #     from airflow.providers.standard.operators.bash import BashOperator
    # except ImportError:
    #     from airflow.operators.bash import BashOperator
    if not has_felis:
        pytest.skip("Felis is not installed in the environment.")

    p = import_module('..meta', package='dlairflow.test')

    get = p.__dict__['get']

    if test_source == 'felis.yaml':
        source = temporary_felis_file
        if 'name4' in item:
            with pytest.raises(ValueError) as excinfo:
                meta = get(source, item)
            assert excinfo.value.args[0] == f"Could not split string '{item}' into schema, table, etc."
        elif item == 'name1.no_such_table':
            with pytest.raises(ValueError) as excinfo:
                meta = get(source, item)
            assert excinfo.value.args[0] == "Could not find a table matching 'no_such_table' in schema 'name1'."
        elif item == 'name1.name2.no_such_column':
            with pytest.raises(ValueError) as excinfo:
                meta = get(source, item)
            assert excinfo.value.args[0] == ("Could not find a column matching " +
                                             "'no_such_column' in table 'name1.name2'.")
        else:
            meta = get(source, item)
            if 'name3' in item:
                assert isinstance(meta, Column)
                assert meta.name == 'name3'
                assert meta.id == 'name1.name2.name3'
            elif 'name2' in item:
                assert isinstance(meta, Table)
                assert meta.name == 'name2'
                assert meta.id == 'name1.name2'
            else:
                assert isinstance(meta, Schema)
                assert meta.name == 'name1'
                assert meta.id == 'name1'
    elif test_source == 'felis_empty_schema.yaml':
        source = temporary_felis_file_empty_schema
        with pytest.warns(UserWarning) as warninfo:
            meta = get(source, item)
        assert isinstance(meta, Schema)
        assert len(meta.tables) == 0
        assert len(warninfo) == 1
        assert warninfo[0].message.args[0] == "Schema 'name1' has no tables."
    elif test_source == 'felis_no_columns.yaml':
        source = temporary_felis_file_no_columns
        with pytest.warns(UserWarning) as warninfo:
            meta = get(source, item)
        assert isinstance(meta, Table)
        assert len(meta.columns) == 0
        assert len(warninfo) == 1
        assert warninfo[0].message.args[0] == "Table 'name1.name2' has no columns. This is unusual."
    else:
        source = test_source
        if item == 'no_such_schema':
            with pytest.raises(ValueError) as excinfo:
                meta = get(source, item)
            assert excinfo.value.args[0] == f"Could not find a schema matching '{item}'."
        elif item == 'has_no_tables':
            with pytest.warns(UserWarning) as warninfo:
                meta = get(source, item)
            assert isinstance(meta, Schema)
            assert len(meta.tables) == 0
            assert len(warninfo) == 1
            assert warninfo[0].message.args[0] == "Schema 'has_no_tables' has no tables."
        elif item == 'name1.no_such_table':
            with pytest.raises(ValueError) as excinfo:
                meta = get(source, item)
            assert excinfo.value.args[0] == "Could not find a table matching 'no_such_table' in schema 'name1'."
        elif item == 'name1.name2':
            meta = get(source, item)
            assert isinstance(meta, Table)
            assert len(meta.columns) == 3
        elif item == 'name1.has_no_columns':
            with pytest.warns(UserWarning) as warninfo:
                meta = get(source, item)
            assert isinstance(meta, Table)
            assert len(meta.columns) == 0
            assert len(warninfo) == 1
            assert warninfo[0].message.args[0] == "Table 'name1.has_no_columns' has no columns. This is unusual."
        elif item == 'name1.name2.unknown_type':
            with pytest.warns(UserWarning) as warninfo:
                meta = get(source, item)
            assert isinstance(meta, Column)
            assert len(warninfo) == 1
            assert warninfo[0].message.args[0] == ("Column 'unknown_type' in table " +
                                                   "'name1.name2' has type 'ARRAY' " +
                                                   "which does not correspond to " +
                                                   "any felis type; using 'text'.")
        elif item == 'name1.name2.no_such_column':
            with pytest.raises(ValueError) as excinfo:
                meta = get(source, item)
            assert excinfo.value.args[0] == ("Could not find a column matching " +
                                             "'no_such_column' in table 'name1.name2'.")
        elif item == 'name1.name2.name3':
            meta = get(source, item)
            assert isinstance(meta, Column)
            assert meta.name == 'name3'
            assert meta.id == 'name1.name2.name3'
        else:
            meta = get(source, item)
            assert isinstance(meta, Schema)
            assert len(meta.tables) == 3
            assert len(meta.tables[0].columns) == 3


@pytest.mark.parametrize('check_description,check_redundant_datatypes,check_tap_table_indexes,check_tap_principal',
                         [(False, False, False, False),
                          (True, True, True, True)])
def test_validate_schema_file(temporary_airflow_home, temporary_felis_file,  # noqa: F811
                              check_description, check_redundant_datatypes,
                              check_tap_table_indexes, check_tap_principal):
    """Test validate_schema_file.
    """
    if not has_felis:
        pytest.skip("Felis is not installed in the environment.")
    p = import_module('..meta', package='dlairflow.test')
    validate_schema_file = p.__dict__['validate_schema_file']
    try:
        validate_schema_file(temporary_felis_file,
                             check_description=check_description,
                             check_redundant_datatypes=check_redundant_datatypes,
                             check_tap_table_indexes=check_tap_table_indexes,
                             check_tap_principal=check_tap_principal)
    except ValidationError as e:
        err = e.errors()
        assert len(err) == 2
        assert err[0]['msg'] == 'Value error, Table is missing a TAP table index'
        assert err[1]['msg'] == 'Value error, Table is missing a TAP table index'


@pytest.mark.parametrize('check_description,check_redundant_datatypes,check_tap_table_indexes,check_tap_principal',
                         [(False, False, False, False),
                          (True, True, True, True)])
def test_validate_schema_file_invalid(temporary_airflow_home, temporary_felis_file_invalid,  # noqa: F811
                                      check_description, check_redundant_datatypes,
                                      check_tap_table_indexes, check_tap_principal):
    """Test validate_schema_file with an invalid file.
    """
    if not has_felis:
        pytest.skip("Felis is not installed in the environment.")
    p = import_module('..meta', package='dlairflow.test')
    validate_schema_file = p.__dict__['validate_schema_file']
    with pytest.raises(TypeError, match="Unknown felis type 'random'"):
        validate_schema_file(temporary_felis_file_invalid,
                             check_description=check_description,
                             check_redundant_datatypes=check_redundant_datatypes,
                             check_tap_table_indexes=check_tap_table_indexes,
                             check_tap_principal=check_tap_principal)


@pytest.mark.parametrize('filename,column_order', [('test_validate_data_files.csv', False),
                                                   ('test_validate_data_files.csv', True),
                                                   ('test_validate_data_files_reordered.csv', False),
                                                   ('test_validate_data_files_reordered.csv', True),
                                                   ('test_validate_data_files_incompatible_type.csv', False),
                                                   ('test_validate_data_files.fits', False),
                                                   ('test_validate_data_files.fits', True),
                                                   ('test_validate_data_files_reordered.fits', False),
                                                   ('test_validate_data_files_reordered.fits', True),
                                                   ('test_validate_data_files_incompatible_type.fits', False)])
def test_validate_data_files(temporary_airflow_home, filename, column_order):  # noqa: F811
    """Test validate_data_files on CSV and FITS files.
    """
    if not has_felis:
        pytest.skip("Felis is not installed in the environment.")
    p = import_module('..meta', package='dlairflow.test')
    validate_data_files = p.__dict__['validate_data_files']
    felis_file = files("dlairflow.test") / "t" / 'test_validate_data_files.yml'
    data_file = files("dlairflow.test") / "t" / filename
    data_format = os.path.splitext(filename)[1][1:]
    if 'reordered' in filename and column_order:
        with pytest.raises(KeyError, match="do not match the columns of"):
            validate_data_files(felis_file, f'{data_format}_table', data_file,
                                data_format=data_format, column_order=column_order)
    elif 'incompatible' in filename:
        with pytest.raises(TypeError, match=r"has an incompatible type \(expected '(long|float)'\)"):
            validate_data_files(felis_file, f'{data_format}_table', data_file,
                                data_format=data_format, column_order=column_order)
    else:
        validate_data_files(felis_file, f'{data_format}_table', data_file,
                            data_format=data_format, column_order=column_order)
        validate_data_files(felis_file, f'{data_format}_table', [data_file, data_file],
                            data_format=data_format, column_order=column_order)


def test_validate_data_files_invalid_schema(temporary_airflow_home, temporary_felis_file_invalid):  # noqa: F811
    """Test validate_data_files with an invalid schema file.
    """
    if not has_felis:
        pytest.skip("Felis is not installed in the environment.")
    p = import_module('..meta', package='dlairflow.test')
    validate_data_files = p.__dict__['validate_data_files']
    with pytest.raises(TypeError, match="Unknown felis type 'random'"):
        validate_data_files(temporary_felis_file_invalid, 'fake_table', None)


def test_validate_data_files_invalid_table(temporary_airflow_home, temporary_felis_file):  # noqa: F811
    """Test validate_data_files with an invalid table name.
    """
    if not has_felis:
        pytest.skip("Felis is not installed in the environment.")
    p = import_module('..meta', package='dlairflow.test')
    validate_data_files = p.__dict__['validate_data_files']
    with pytest.raises(ValueError, match="'fake_table' is not defined"):
        validate_data_files(temporary_felis_file, 'fake_table', None)
    with pytest.raises(ValueError, match="Unknown type 'fake' for data files"):
        validate_data_files(temporary_felis_file, 'table2', 'path', data_format='fake')


def test_convert_bool(temporary_airflow_home):  # noqa: F811
    """Test the boolean converter for CSV files.
    """
    p = import_module('..meta', package='dlairflow.test')
    convert_bool = p.__dict__['_convert_bool']
    for T in ('T', 'TRUE', 'yes', '1'):
        assert convert_bool(T)
    for F in ('f', 'False', 'NO', '0'):
        assert not convert_bool(F)
    with pytest.raises(ValueError, match="could not convert string to bool"):
        convert_bool('foo')


@pytest.mark.parametrize('db_type,hook', [('postgresql', 'PostgresHook'),
                                          ('sqlite', 'SqliteHook'),
                                          ('mysql', 'MysqlHook')])
def test__connection_to_sqlalchemy_url(monkeypatch, temporary_airflow_home, db_type, hook):  # noqa: F811
    """Test validation of database tables.

    Note that DatabaseDiff currently has some problems with PostgreSQL,
    so we'll mock up a number of functions.
    """
    mock_hook = MagicMock()
    mock_hook.sqlalchemy_url = f"{db_type}://mock:mock@mock/mock"
    mock_Hook = MagicMock()
    mock_Hook.return_value = mock_hook
    if db_type != 'mysql':
        monkeypatch.setattr(f'dlairflow.meta.{hook}', mock_Hook)
    # def mock_environment(connection):
    #     return {'PGUSER': 'mock', 'PGPASSWORD': 'mock', 'PGHOST': 'mock', 'PGDATABASE': 'mock'}
    # monkeypatch.setattr('dlairflow.meta._connection_to_environment', mock_environment)
    p = import_module('..meta', package='dlairflow.test')
    _connection_to_sqlalchemy_url = p.__dict__['_connection_to_sqlalchemy_url']
    if db_type == 'mysql':
        with pytest.raises(ValueError, match='Unsupported database type'):
            url = _connection_to_sqlalchemy_url('foo', db_type=db_type)
    else:
        url = _connection_to_sqlalchemy_url('foo', db_type=db_type)
        assert url == f"{db_type}://mock:mock@mock/mock"


def test_validate_database(monkeypatch, temporary_airflow_home, temporary_felis_file):  # noqa: F811
    """Test validation of database tables.

    Note that DatabaseDiff currently has some problems with PostgreSQL,
    so we'll mock up a number of functions.
    """
    if not has_felis:
        pytest.skip("Felis is not installed in the environment.")

    def mock_url(connection, db_type):
        return 'mock://mock:mock@mock/mock'

    monkeypatch.setattr('dlairflow.meta._connection_to_sqlalchemy_url', mock_url)

    def mock_create_metadata(FILE, id_generation=False):
        return FILE.read()

    monkeypatch.setattr('dlairflow.meta.create_metadata', mock_create_metadata)
    mock_create_database_context_value = MagicMock()
    mock_create_database_context_value.engine = 'foo'
    mock_create_database_context_manager = MagicMock()
    mock_create_database_context_manager.__enter__.return_value = mock_create_database_context_value
    mock_create_database_context = MagicMock(return_value=mock_create_database_context_manager)
    monkeypatch.setattr('dlairflow.meta.create_database_context', mock_create_database_context)

    def mock_DatabaseDiff(schema, engine):
        return 'foo'

    monkeypatch.setattr('dlairflow.meta.DatabaseDiff', mock_DatabaseDiff)
    p = import_module('..meta', package='dlairflow.test')
    validate_database = p.__dict__['validate_database']
    diff = validate_database(temporary_felis_file, 'connection')
    assert diff == 'foo'
