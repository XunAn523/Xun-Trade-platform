"""The only TradeCore namespace permitted to bridge frozen P0 compatibility."""

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .emt_trading_platform import (
        OFFICIAL_TRADER_API,
        OFFICIAL_TRADER_SPI,
        CapabilityReport,
        CapabilityStatus,
        EmtTraderFacade,
        FastSpiV2NativeIngressPort,
        NativeInvocation,
        QueryCompletion,
        QueryHandle,
        SideEffectPermit,
        build_trader_spi_v2_bridge,
        inspect_trader_api,
        python_api_name,
        python_callback_name,
        register_official_trader_spi_v2_kinds,
    )
    from .legacy_order_gateway import (
        LegacyCanonicalInstruction,
        LegacyInvocationContext,
        LegacyOmsPort,
        LegacyOrderGatewayBridge,
        LegacyOrderRequest,
    )


__all__ = [
    "LegacyCanonicalInstruction",
    "LegacyInvocationContext",
    "LegacyOmsPort",
    "LegacyOrderGatewayBridge",
    "LegacyOrderRequest",
    "OFFICIAL_TRADER_API",
    "OFFICIAL_TRADER_SPI",
    "CapabilityReport",
    "CapabilityStatus",
    "EmtTraderFacade",
    "FastSpiV2NativeIngressPort",
    "NativeInvocation",
    "QueryCompletion",
    "QueryHandle",
    "SideEffectPermit",
    "build_trader_spi_v2_bridge",
    "inspect_trader_api",
    "python_api_name",
    "python_callback_name",
    "register_official_trader_spi_v2_kinds",
]


def __getattr__(name: str) -> Any:
    if name not in __all__:
        raise AttributeError(name)
    # Load the legacy root before its compatibility re-exports. Otherwise the
    # legacy root -> EMT adapter -> compatibility catalog cycle sees a partial
    # emt_trading_platform module when compatibility is the first import.
    import_module("emt_gateway")
    module = "legacy_order_gateway" if name.startswith("Legacy") else "emt_trading_platform"
    value = getattr(import_module(f"{__name__}.{module}"), name)
    globals()[name] = value
    return value
