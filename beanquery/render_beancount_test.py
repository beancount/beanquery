__license__ = "GNU GPLv2"

import datetime
import io
import unittest

from beancount import loader
from beancount.core import data
from beancount.core import display_context

from beanquery import ProgrammingError
from beanquery.cursor import Column
from beanquery.render import beancount as beancount_render


class TestBeancountRender(unittest.TestCase):

    def setUp(self):
        self.dcontext = display_context.DisplayContext()
        self.out = io.StringIO()

    def render(self, desc, rows):
        return beancount_render.render(desc, rows, self.out, dcontext=self.dcontext)

    def test_empty(self):
        self.render([], [])
        self.assertEqual(self.out.getvalue(), '')

    def test_transaction_entry(self):
        entries, _, _ = loader.load_string("""
          2020-01-01 open Assets:Cash USD
          2020-01-02 * "pay"
            Assets:Cash   1 USD
            Expenses:Food
        """)
        txn = next(e for e in entries if isinstance(e, data.Transaction))
        self.render([Column('entry', object)], [(txn,)])
        self.assertIn('2020-01-02 * "pay"', self.out.getvalue())

    def test_multiple_columns(self):
        with self.assertRaisesRegex(
                ProgrammingError,
                'exactly one column.*SELECT entry'):
            self.render(
                [Column('date', datetime.date), Column('narration', str)],
                [(datetime.date(2020, 1, 1), 'foo')],
            )

    def test_non_entry_value(self):
        with self.assertRaisesRegex(
                ProgrammingError,
                'can only render ledger entries.*date'):
            self.render([Column('date', datetime.date)], [(datetime.date(2020, 1, 1),)])
