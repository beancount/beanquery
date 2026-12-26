beanquery: Customizable lightweight SQL query tool
==================================================

beanquery is a customizable and extensible lightweight SQL query tool
that works on tabular data, including `Beancount`__ ledger data.

__ https://beancount.github.io/

Quoting metadata keys
---------------------

Use single quotes for literal metadata keys in a query. For example, to find
postings with a ``location`` key on the posting or its parent transaction:

.. code-block:: sql

   SELECT date, narration, any_meta('location')
   WHERE any_meta('location') IS NOT NULL

Double quotes can denote a column name. In a postings query,
``any_meta("location")`` looks up the key given by the built-in ``location``
column rather than the literal key ``location``. For backward compatibility,
a double-quoted token that does not match a column is treated as a string.
