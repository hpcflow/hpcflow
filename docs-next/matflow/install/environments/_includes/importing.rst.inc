If you already have environment definitions, for example from a colleague or an
older configuration, import them with ``matflow env provision --from-file``.

The source can be a local file or a URL. It contains one definition or a list of
them, in the same format as MatFlow's ``configured_envs.yaml``. If several
definitions have the same name, use ``--specifier`` to select one.
``--from-file`` cannot be combined with ``--source``.

Imported environments are external: MatFlow saves the definition in its
configuration but does not install or check the software it refers to. You can
delete the source YAML after a successful import. Keep it if you want to edit
the definition and re-import it with ``--replace``.

``--from-file`` replaces the deprecated ``matflow env import`` command, which
now forwards to it.

For a complete example, see :ref:`provisioning-from-file-damask`.
