Supplying and selecting values
------------------------------

Use the task's ``inputs`` mapping to supply a value directly.
If you omit an input, the engine searches available sources using the schema
and workflow dependency rules. Inspect which source was selected when more than
one earlier task produces the same parameter.

For an explicit upstream source, use ``input_sources`` with the input parameter
as the key and a ``task.<task-name>`` reference as the value.
The worked example above gives a concrete reference for this workflow.

Parameter definitions, schema input/output declarations, and propagation settings
serve different purposes. A schema input can control propagation behavior;
it does not change the scientific meaning of the parameter. Keep the default
behavior for these introductory examples. For advanced selection rules, see the
detailed reference linked from :doc:`../../reference/index`.

Types, constructors and units
-----------------------------

A parameter can use a domain-specific Python value class with validation and
constructors. A plain list or scalar is sufficient for these teaching examples.
Do not assume that a parameter name alone provides shape validation or unit
conversion. Document units and check them at the script boundary.

Supported constructor forms such as ``parameter::constructor`` create values;
they do not select an upstream task. See :doc:`../../reference/syntax`.

Common mistakes
---------------

* Supplying a fixed task input can change the intended upstream dependency.
* Similar parameter names do not establish a connection: the declared parameter
  must match.
* A list-valued parameter is one value, while a sequence produces multiple cases.
* Missing script output keys leave later tasks without their required data.

Continue with :doc:`sequences` to vary inputs while reusing these task schemas.
