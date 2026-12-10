Parameters are the data interface between tasks. A schema declares which
parameters it consumes and produces; a task supplies values or obtains them
from upstream work.

Distinguish a **parameter definition** from a **parameter value**.
The definition identifies the kind of data. Individual elements hold concrete
values of that kind. A Python list can itself be one value: passing an array
does not automatically create a task element for every array entry.

In the example from :doc:`tasks`, each task receives and returns whole lists
or scalars. Only :doc:`sequences` changes how many cases are generated.
