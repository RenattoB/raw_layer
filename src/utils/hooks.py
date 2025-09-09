import importlib
import inspect

from functools import partial
from omegaconf import OmegaConf as oc


def retrieve_hook_function(
    hook_label: str,
    hook_props: dict,
):
    hook_module_path = hook_label.split(".")
    hook_func = dict(inspect.getmembers(
        importlib.import_module(
            f"src.hooks.{'.'.join(hook_module_path[:-1])}"
        )
    ))[hook_module_path[-1]]
    
    hook_params = oc.select(
        hook_props,
        "params",
        default=None
    )
    if hook_params:
        hook_func = partial(
            hook_func,
            **hook_params,
        )
    return hook_func
        