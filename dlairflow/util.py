# Licensed under a BSD-style 3-clause license - see LICENSE.md.
# -*- coding: utf-8 -*-
"""
dlairflow.util
==============

Generic, low-level utility functions. Some functions may be intended
for internal use by the package itself.
"""
import os


def user_scratch(user_key):
    """A standard, per-user scratch directory.

    This function simply returns a path. It does not guarantee the directory exists.
    The environment variable :envvar:`DLAIRFLOW_SCRATCH_ROOT` must be set.

    Parameters
    ----------
    user_key : :class:`str`
        The key associated with the a user's scratch space. This can be any
        arbitrary string such as a single DAG owner, *e.g.* ``dag.owner``.

    Returns
    -------
    :class:`str`
        The name of the directory.

    Raises
    ------
    :exc:`KeyError`
        If :envvar:`DLAIRFLOW_SCRATCH_ROOT` is not set.
    :exc:`ValueError`
        If :envvar:`DLAIRFLOW_SCRATCH_ROOT` is set but *empty*.
    """
    root = os.environ['DLAIRFLOW_SCRATCH_ROOT']
    if not root:
        raise ValueError("DLAIRFLOW_SCRATCH_ROOT is set but empty!")
    return os.path.join(root, user_key)


def ensure_sql():
    """Ensure that ``${AIRFLOW_HOME}/dags/sql`` exists.

    Returns
    -------
    :class:`str`
        The full path to the directory.

    Raises
    ------
    :exc:`KeyError`
        If :envvar:`AIRFLOW_HOME` is not defined.
    """
    sql_dir = os.path.join(os.environ['AIRFLOW_HOME'], 'dags', 'sql')
    os.makedirs(sql_dir, exist_ok=True)
    return sql_dir


def prepare_template_parameter(value):
    """Convert ``value`` to a string or set of strings according to the rules
    defined below.

    Parameters
    ----------
    value : :class:`str` or list-like
        The value to convert. If the value is not a :class:`str`, assume it
        is an iterable such as a :class:`list` or :class:`tuple`.

    Returns
    -------
    :class:`str` or :class:`list`
        If ``value`` is an iterable object, return a list, otherwise just
        return a string.

    Notes
    -----
    1. If ``value`` is ``None`` return ``None``.
    2. If ``value`` is a plain string and starts with ``params.``, wrap
       it in braces for template expansion.
    3. If ``value`` is a plain string but does not start with ``params``,
       return ``value``.
    4. If ``value`` is an iterable, recursively apply this function to its
       entries.
    """
    if value is None:
        return None
    if isinstance(value, str):
        if value.startswith('params.'):
            return f"{{{{ {value} }}}}"
        else:
            return value
    else:
        return [prepare_template_parameter(entry) for entry in value]
