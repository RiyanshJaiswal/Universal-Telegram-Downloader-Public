from __future__ import annotations

import asyncio
import os
import signal


async def terminate_process_tree(process: asyncio.subprocess.Process, grace_seconds: float = 5.0) -> None:
    """Terminate a subprocess and its children when it was started in a new session."""
    if process.returncode is not None:
        return

    try:
        if os.name == "nt":
            process.terminate()
        else:
            os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass

    try:
        await asyncio.wait_for(process.wait(), timeout=grace_seconds)
        return
    except asyncio.TimeoutError:
        pass

    try:
        if os.name == "nt":
            process.kill()
        else:
            os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    await process.wait()


async def communicate_with_timeout(
    process: asyncio.subprocess.Process,
    timeout_seconds: float,
    operation: str,
    input_data: bytes | None = None,
) -> tuple[bytes, bytes]:
    communication = asyncio.create_task(process.communicate(input_data))
    try:
        return await asyncio.wait_for(asyncio.shield(communication), timeout=timeout_seconds)
    except asyncio.TimeoutError as exc:
        await terminate_process_tree(process)
        await communication
        raise TimeoutError(f"{operation} exceeded the {timeout_seconds:g}-second timeout.") from exc
    except asyncio.CancelledError:
        await terminate_process_tree(process)
        await asyncio.shield(communication)
        raise
