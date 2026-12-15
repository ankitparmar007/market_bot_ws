import asyncio
from datetime import date

from pymongo import UpdateOne

from server.api.exceptions import AppException
from server.api.models import ErrorResponse, SuccessResponse
from server.db.collections import Collections
from server.modules.indices.repository import IndicesRepository
from server.modules.options.models import ContractModel, OIChangesModel, OptionChain
from server.modules.stocks.repository import StockRepository
from server.modules.token.enums import Developer
from server.modules.upstox.services import UpstoxServices
from server.utils.is_dt import IndianDateTime
from server.utils.logger import log


class OptionServices:
    # Use local lambdas to avoid repeated deep attribute lookups inside sum
    @staticmethod
    def c_prev(s: OptionChain):
        return s.call_options.market_data.prev_oi

    @staticmethod
    def p_prev(s: OptionChain):
        return s.put_options.market_data.prev_oi

    @staticmethod
    def c_now(s: OptionChain):
        return s.call_options.market_data.oi

    @staticmethod
    def p_now(s: OptionChain):
        return s.put_options.market_data.oi

    @classmethod
    async def calculate_oi_change(
        cls,
        symbol: str,
        instrument_key: str,
        expiry_date: date,
        open_price: float,
        percentage_change: float,
        lot_size: int,
        strikes: list[OptionChain],
    ) -> tuple[dict, OIChangesModel]:

        percentage_change = percentage_change / 100
        upper_limit = open_price + (open_price * percentage_change)
        lower_limit = open_price - (open_price * percentage_change)

        # Generator to avoid creating a list
        filtered = (s for s in strikes if lower_limit < s.strike_price < upper_limit)

        # Materialize filtered once so we don't iterate it 4 times
        filtered_list = list(filtered)

        prev_call_oi = sum(OptionServices.c_prev(s) for s in filtered_list)
        prev_put_oi = sum(OptionServices.p_prev(s) for s in filtered_list)
        call_oi = sum(OptionServices.c_now(s) for s in filtered_list)
        put_oi = sum(OptionServices.p_now(s) for s in filtered_list)

        call_oi_change = call_oi - prev_call_oi
        put_oi_change = put_oi - prev_put_oi

        call_pct = (call_oi_change / prev_call_oi * 100) if prev_call_oi else 0
        put_pct = (put_oi_change / prev_put_oi * 100) if prev_put_oi else 0

        net_pct = put_pct - call_pct

        # All Strikes PCR
        all_prev_call_oi = sum(OptionServices.c_prev(s) for s in strikes)
        all_prev_put_oi = sum(OptionServices.p_prev(s) for s in strikes)
        all_call_oi = sum(OptionServices.c_now(s) for s in strikes)
        all_put_oi = sum(OptionServices.p_now(s) for s in strikes)

        all_strikes_prev_pcr = (
            all_prev_put_oi / all_prev_call_oi if all_prev_call_oi else 0
        )
        all_strikes_current_pcr = all_put_oi / all_call_oi if all_call_oi else 0

        all_strikes_pcr_percentage_change = (
            (all_strikes_current_pcr - all_strikes_prev_pcr) / all_strikes_prev_pcr
        ) * 100

        return (
            {
                "symbol": symbol,
                "instrument_key": instrument_key,
                "expiry_date": expiry_date.isoformat(),
                "lot_size": lot_size,
                "strikes": [s.model_dump() for s in strikes],
                "updated_at": IndianDateTime.now_isoformat(),
            },
            OIChangesModel(
                call_oi_change=call_oi_change / lot_size,
                put_oi_change=put_oi_change / lot_size,
                call_oi_change_percent=round(call_pct, 2),
                put_oi_change_percent=round(put_pct, 2),
                net_oi_change_percent=round(net_pct, 2),
                all_strikes_prev_pcr=round(all_strikes_prev_pcr, 2),
                all_strikes_current_pcr=round(all_strikes_current_pcr, 2),
                all_strikes_pcr_percentage_change=round(
                    all_strikes_pcr_percentage_change, 2
                ),
            ),
        )

    @staticmethod
    async def update_option_chain_and_oi(developer: Developer = Developer.RACHIT):
        stocks = await StockRepository.all_stocks()
        stock_oi_updates: list[UpdateOne] = []
        indices_oi_updates: list[UpdateOne] = []
        option_chain_updates: list[UpdateOne] = []
        print("Updating option chain and OI for stocks...")
        for stock in stocks:
            await asyncio.sleep(0.1)

            contracts = await OptionServices.get_contracts(stock.instrument_key)

            contract = None

            try:
                contract = contracts[0]
            except IndexError:
                print(f"No contract found for {stock.symbol}, skipping...")
                continue

            expiry_date = contract.expiry
            lot_size = contract.lot_size
            strikes = await UpstoxServices.option_chain(
                instrument_key=stock.instrument_key,
                expiry_date=expiry_date,
                developer=developer,
            )
            # print(f"Updating option chain for {stock.symbol}")
            try:
                option_chain, oi_update = await OptionServices.calculate_oi_change(
                    symbol=stock.symbol,
                    instrument_key=stock.instrument_key,
                    expiry_date=expiry_date,
                    open_price=stock.ohlc.open,
                    percentage_change=5,
                    lot_size=lot_size,
                    strikes=strikes,
                )
                option_chain_updates.append(
                    UpdateOne(
                        upsert=True,
                        filter={"symbol": stock.symbol},
                        update={"$set": option_chain},
                    ),
                )
                stock_oi_updates.append(
                    UpdateOne(
                        upsert=True,
                        filter={"symbol": stock.symbol},
                        update={"$set": {"oi_changes": oi_update.model_dump()}},
                    ),
                )
            except AppException as e:
                print(f"Error updating {stock.symbol}: {e}")
                continue

        indices = await IndicesRepository.all_indices(only_option=True)
        print(
            f"Updating option chain and OI for indices... {len(indices)} indices found"
        )
        for index in indices:
            await asyncio.sleep(0.1)
            # print(f"Updating option chain for {index.symbol}")

            contracts = await OptionServices.get_contracts(index.instrument_key)
            contract = None

            try:
                contract = contracts[0]
            except IndexError:
                print(f"No contract found for {index.symbol}, skipping...")
                continue

            expiry_date = contract.expiry
            lot_size = contract.lot_size

            strikes = await UpstoxServices.option_chain(
                instrument_key=index.instrument_key,
                expiry_date=expiry_date,
                developer=developer,
            )

            try:
                option_chain, oi_update = await OptionServices.calculate_oi_change(
                    symbol=index.symbol,
                    instrument_key=index.instrument_key,
                    expiry_date=expiry_date,
                    open_price=index.ohlc.open,
                    percentage_change=1,
                    lot_size=lot_size,
                    strikes=strikes,
                )
                option_chain_updates.append(
                    UpdateOne(
                        upsert=True,
                        filter={"symbol": index.symbol},
                        update={"$set": option_chain},
                    ),
                )
                indices_oi_updates.append(
                    UpdateOne(
                        upsert=True,
                        filter={"symbol": index.symbol},
                        update={"$set": {"oi_changes": oi_update.model_dump()}},
                    ),
                )

            except AppException as e:
                print(f"Error updating {index.symbol}: {e}")
                continue

        print(
            f"Option chain updates prepared: {len(option_chain_updates)},  Indices OI updates prepared: {len(indices_oi_updates)}"
        )
        if option_chain_updates:
            res1 = await Collections.stocks.bulk_update(stock_oi_updates)
            res2 = await Collections.indices.bulk_update(indices_oi_updates)
            res3 = await Collections.option_chain.bulk_update(option_chain_updates)

            if res1.acknowledged and res2.acknowledged and res3.acknowledged:
                return SuccessResponse(
                    message=f"[update_option_chain_and_oi] Stocks Updated {res1.modified_count}, Indices Updated {res2.modified_count} and Option Chain Updated {res3.modified_count}"
                ).model_dump()
            else:
                return ErrorResponse(
                    message="[update_option_chain_and_oi] No oi were updated."
                ).model_dump()

    @classmethod
    async def get_contracts(cls, instrument_key: str) -> list[ContractModel]:
        contracts_doc = await Collections.option_contracts.find_one(
            {"instrument_key": instrument_key}
        )
        if contracts_doc:
            return [ContractModel(**item) for item in contracts_doc["contracts"]]
        else:
            contracts = await UpstoxServices.option_contract(
                instrument_key=instrument_key
            )

            # Keep only one contract per unique expiry
            unique_contracts_by_expiry: dict[date, ContractModel] = {}
            for contract in contracts:
                if contract.expiry not in unique_contracts_by_expiry:
                    unique_contracts_by_expiry[contract.expiry] = contract

            unique_contracts = list(unique_contracts_by_expiry.values())

            res = await Collections.option_contracts.update_one(
                {"instrument_key": instrument_key},
                {
                    "$set": {
                        "contracts": [item.model_dump() for item in unique_contracts],
                        "instrument_key": instrument_key,
                        "timestamp": IndianDateTime.now().isoformat(),
                    }
                },
                upsert=True,
            )
            if res.acknowledged:
                log.info(
                    f"[{cls.__name__}.get_contracts] Contracts saved successfully for {instrument_key}"
                )
            return unique_contracts
