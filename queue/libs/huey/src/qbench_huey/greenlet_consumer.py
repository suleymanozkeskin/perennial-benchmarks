"""Start `huey_consumer` after gevent's monkey-patch, as Huey's docs require for greenlet workers.

The patch must come before the consumer, the tasks and the libraries they use are
imported, so this module patches first and imports Huey's consumer only after.
The arguments are those of `huey_consumer`, for example
`qbench_huey.tasks.io_huey -k greenlet -w 100 -M 500 -q`.
"""

from gevent import monkey


class MonkeyPatchDefect(RuntimeError):
    """gevent did not patch the socket module, so the greenlet workers would block one another."""


def main() -> None:
    """Patch with gevent, check the patch, then run Huey's consumer with this process's arguments.

    The consumer parses the arguments and runs until it stops, as the `huey_consumer` script does.
    Raises `MonkeyPatchDefect` if the socket module is not patched after `patch_all`.
    """
    _ = monkey.patch_all()
    if not monkey.is_module_patched("socket"):
        raise MonkeyPatchDefect("gevent.monkey.patch_all() left the socket module unpatched")
    from huey.bin.huey_consumer import consumer_main

    _ = consumer_main()


if __name__ == "__main__":
    main()
