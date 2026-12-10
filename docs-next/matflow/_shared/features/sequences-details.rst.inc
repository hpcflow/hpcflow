Repeats
-------

Use ``repeats: 3`` on a task when you want repeated cases with the same
nominal inputs. Repeats are useful for stochastic calculations, but they do not
make a deterministic calculation produce different scientific results.
A stochastic script needs an appropriate random-seed strategy.

A repeat count of three combined with two sequence cases produces six elements
for that task. Check the actual element counts before submitting a large sweep.

Common mistakes
---------------

* Using a list-valued input when you intended several independent elements.
* Giving two independent variables the same nesting order accidentally.
* Pairing sequences of incompatible lengths.
* Forgetting that extra nesting levels and repeats multiply the workload.
* Expecting downstream tasks to reduce all elements automatically.
  Use :doc:`groups` when an operation needs several cases together.

Start with the small paired example, inspect its values, then run the combined
example. Keep the scientific calculation unchanged while learning the
sequence syntax.
