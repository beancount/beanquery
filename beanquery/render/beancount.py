from beancount.core import data
from beancount.core import display_context
from beancount.parser import printer

from beanquery.errors import ProgrammingError


def _extract_entries(desc, rows):
    if not rows:
        return []

    if desc is not None and len(desc) != 0:
        ncols = len(desc)
        names = ', '.join(col.name for col in desc)
    else:
        ncols = len(rows[0])
        names = str(ncols)

    if ncols != 1:
        raise ProgrammingError(
            'The beancount output format requires exactly one column of '
            f'ledger entries per row; this query returns {ncols} columns'
            + (f' ({names})' if names else '')
            + '. Select the entry column instead, e.g. '
            '`SELECT entry WHERE ...` or `SELECT DISTINCT entry WHERE ...`.'
        )

    entries = []
    for row in rows:
        if len(row) != 1:
            raise ProgrammingError(
                'The beancount output format requires exactly one column of '
                f'ledger entries per row; a result row has {len(row)} values.'
            )
        entry = row[0]
        if not isinstance(entry, data.ALL_DIRECTIVES):
            raise ProgrammingError(
                'The beancount output format can only render ledger entries '
                f'(transactions, open, close, price, etc.); got '
                f'{type(entry).__name__} instead. '
                'Select the entry column, e.g. `SELECT entry WHERE ...`.'
            )
        entries.append(entry)
    return entries


def render(desc, rows, file, *, dcontext, **kwargs):
    # Create a display context that renders all numbers with their
    # natural precision, but honors the commas option in the ledger.
    commas = dcontext.commas
    dcontext = display_context.DisplayContext()
    dcontext.set_commas(commas)
    return printer.print_entries(_extract_entries(desc, rows), dcontext, file=file)
