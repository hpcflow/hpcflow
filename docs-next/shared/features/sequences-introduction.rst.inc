A **sequence** varies a task input to create multiple elements.
Each element receives one value from each applicable sequence. The existing
task schemas can be reused unchanged.

The ``path`` identifies the varying field, for example ``inputs.some_parameter``.
The ``values`` list supplies its cases. Use ``nesting_order`` explicitly
when combining sequences so the intended pairing is visible to a reviewer.

.. list-table::
   :header-rows: 1

   * - Sequence nesting
     - Result
   * - The same nesting order
     - Pair corresponding entries; the sequences must have compatible lengths.
   * - Different nesting orders
     - Generate combinations; lower nesting orders are outer loops.

For two sequences of length two, pairing creates two cases and independent
nesting creates four. Downstream tasks that consume the results inherit the
corresponding case dependencies; they do not automatically collect all results
into one list.
