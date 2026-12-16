# Licensed under a BSD-style 3-clause license - see LICENSE.md.
# -*- coding: utf-8 -*-
"""Test dlairflow.util.
"""
import os
import pytest
from ..util import user_scratch, ensure_sql, prepare_template_parameter
from .test_postgresql import temporary_airflow_home  # noqa: F401


def test_user_scratch(monkeypatch):
    """Test scratch dir.
    """
    monkeypatch.setenv('DLAIRFLOW_SCRATCH_ROOT', '/data0/datalab')
    assert user_scratch('owner') == os.path.join('/data0', 'datalab', 'owner')


def test_user_scratch_missing_exception():
    """Test scratch dir when environment variable is missing.
    """
    with pytest.raises(KeyError) as excinfo:
        _ = user_scratch('owner')
    assert excinfo.value.args[0] == 'DLAIRFLOW_SCRATCH_ROOT'


def test_user_scratch_empty_exception(monkeypatch):
    """Test scratch dir when environment variable set but empty.
    """
    monkeypatch.setenv('DLAIRFLOW_SCRATCH_ROOT', '')
    with pytest.raises(ValueError) as excinfo:
        _ = user_scratch('owner')
    assert excinfo.value.args[0] == 'DLAIRFLOW_SCRATCH_ROOT is set but empty!'


def test_ensure_sql(temporary_airflow_home):  # noqa: F811
    """Test SQL directory creation.
    """
    assert ensure_sql() == str(temporary_airflow_home / 'dags' / 'sql')
    assert os.path.isdir(str(temporary_airflow_home / 'dags' / 'sql'))


def test_ensure_sql_no_home():
    """Test ensure_sql without AIRFLOW_HOME.
    """
    with pytest.raises(KeyError):
        _ = ensure_sql()


@pytest.mark.parametrize('value,result', [('value1', 'value1'),
                                          ('params.value1', '{{ params.value1 }}'),
                                          (None, None),
                                          (['value1', 'params.value2', None],
                                           ['value1', '{{ params.value2 }}', None])])
def test_prepare_template_parameter(value, result):
    """Test formatting of runtime parameters
    """
    assert prepare_template_parameter(value) == result
