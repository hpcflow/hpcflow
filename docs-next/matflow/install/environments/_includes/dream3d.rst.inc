MatFlow's ``dream_3D`` can provision DREAM.3D 6.5.171 together with its Python
preprocessing/parsing environment. The final legacy release is now
`available on request from BlueQuartz <https://dream3d.bluequartz.net/Download/>`_.
The old public binary URLs are unavailable. DREAM3D-NX is a separate successor.

To import an existing extracted Windows distribution::

    matflow env provision dream_3D --var dream3d_source "C:\software\DREAM3D-6.5.171-Win64"

Local directories are hashed and reused in place, preserving their existing
setup. Archives are hashed and extracted into managed storage. For a vendor HTTPS link, provide ``dream3d_source`` and a
known archive checksum using ``--var dream3d_sha256 SHA256``. Set
``dream3d_subdir`` if the archive has a top-level folder. The built-in definition
selects Windows x86-64 or Linux x86-64 and provides both ``dream_3D_runner`` and
``python_script`` for existing MatFlow tasks.

Checks verify the distribution and Python environment, then execute an empty
pipeline. Help/version flags are avoided because this Windows build can display
a modal dialog. Qt is configured for headless execution. Reuse and submission checks do not download software. Managed archive
extractions do not need the source archive; existing directories remain in use.
Directory sources are not copied. Archive sources require enough space for the
managed extraction. Both the Python installation and native distribution must
remain accessible to execution nodes. Linux execution still needs
validation with a vendor Linux archive.

On Windows, the built-in definition applies Windows 8 compatibility
(``WIN8RTM``) only to the PipelineRunner child process. This matches the working
setting on the supplied Windows installation and avoids changing the registry or
compatibility of Python and other jobs. Custom catalogues can disable it with
``windows_compatibility: null``. The option is ignored on Linux.
