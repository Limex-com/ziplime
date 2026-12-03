import importlib.util
import logging
import sys

import structlog

from ziplime.config.base_algorithm_config import BaseAlgorithmConfig


class AlgorithmFile:

    def __init__(self, algorithm_file: str, algorithm_config_file: str | None = None,
                 logger: logging.Logger = structlog.get_logger(__name__),
                 config: dict | None = None, *, forbid_extra: bool = False) -> None:
        """
        Initializes the algorithm environment by loading the specified algorithm script and its optional
        configuration file. The module is dynamically imported and expected functions are retrieved
        to set up the lifecycle of the algorithm.

        Args:
            algorithm_file (str): Path to the file containing the algorithm script to be executed.
            algorithm_config_file (str | None): Path to the configuration file for the algorithm, optional.
            config (dict | None): The configuration itself, validated by the script's config class --
                what a metastrategy passes for each strategy it runs (``context.strategy``), one
                dict per combination of a parameter grid. Takes the place of the file.
            forbid_extra (bool): Reject undeclared fields in the configuration and its nested models.

        Raises:
            Exception: If the specified module cannot be found or loaded.

        Attributes:
            algorithm_text (str): The content of the algorithm file as raw text.
            initialize (Callable): The initialize function from the loaded algorithm, defines algorithm setup
                code. Defaults to a no-operation function if not provided in the script.
            handle_data (Callable): The handle_data function from the loaded algorithm, defines data
                handling logic. Defaults to a no-operation function if not provided in the script.
            before_trading_start (Callable): The before_trading_start function from the loaded algorithm,
                defines logic to be executed before the trading session is started. Defaults to a
                no-operation function if not provided in the script.
            analyze (Callable): An optional analyze function in the loaded algorithm, only executed
                after the main algorithm run. Defaults to a no-operation function if not provided in
                the script.
            compute_signals (Callable | None): Optional vectorised half of the strategy, computed
                once over the whole price history before the first bar and read one row at a time
                from ``handle_data``. See :mod:`ziplime.vectorized.signals`.
            warmup (int): Bars of history loaded before the run's start for ``compute_signals`` to
                warm its indicators on, taken from a module-level ``WARMUP``. Defaults to 0.
            config (BaseAlgorithmConfig): An instance of either a custom configuration class defined in the
                script or the base configuration class `BaseAlgorithmConfig`, loaded using the algorithm
                configuration file or default parameters.
        """

        def noop(*args, **kwargs):
            pass

        async def async_noop(*args, **kwargs):
            """The default for the two hooks the engine awaits.

            An algorithm that schedules all of its work with ``schedule_function`` defines no
            module-level ``handle_data`` -- that is the ordinary zipline shape -- and a plain
            ``def`` here returns ``None``, which the engine then awaits on the first bar.
            """
            pass

        with open(algorithm_file, "r", encoding="utf-8") as f:
            self.algorithm_text = f.read()
        #: Where the script is: a metastrategy finds the strategies it names next to it.
        self.algorithm_file = algorithm_file

        module_name = "ziplime.ziplime_algorithm"  # TODO: check if we need to modify this
        spec = importlib.util.spec_from_file_location(module_name, algorithm_file)
        if spec and spec.loader:
            # Create a module based on the spec
            module = importlib.util.module_from_spec(spec)

            # Register the module in sys.modules so it can be found by other modules
            sys.modules[module_name] = module

            # Execute the module in its own namespace
            spec.loader.exec_module(module)
        else:
            raise Exception(f"No module found: {algorithm_file}")
        self._logger = logger
        self.initialize = module.__dict__.get("initialize", async_noop)
        self.handle_data = module.__dict__.get("handle_data", async_noop)
        self.before_trading_start = module.__dict__.get("before_trading_start", noop)
        # The vectorised half, if the strategy has one. Deliberately a plain `def`: it is array
        # work over history that is already loaded, and an `async def` here would invite awaiting
        # per-bar reads inside the one function whose whole purpose is not to do them.
        self.compute_signals = module.__dict__.get("compute_signals", None)
        self.warmup = int(module.__dict__.get("WARMUP", 0) or 0)
        # Optional analyze function, gets called after run
        self.analyze = module.__dict__.get("analyze", noop)
        self.config_class = next((obj for obj in module.__dict__.values()
                                  if isinstance(obj, type) and obj is not BaseAlgorithmConfig
                                  and issubclass(obj, BaseAlgorithmConfig)), None)
        config_class = self.config_class or BaseAlgorithmConfig
        extra = "forbid" if forbid_extra else None
        if self.config_class is not None and config is None and algorithm_config_file is None:
            self._logger.warning(
                f"No config or config file was provided for {algorithm_file}. "
                f"Using {config_class.__name__} defaults where available."
            )
        if config is None and algorithm_config_file is not None:
            with open(algorithm_config_file, "r", encoding="utf-8") as f:
                self.config = config_class.model_validate_json(f.read(), extra=extra)
        else:
            self.config = config_class.model_validate({} if config is None else config, extra=extra)
