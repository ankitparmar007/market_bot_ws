from datetime import date

from server.api import api_client
from server.api.exceptions import AppException, NotFoundException
from server.modules.options.models import ContractModel, OptionChain
from server.modules.token.enums import Developer
from server.modules.token.repository import TokenRepository


class UpstoxServices:
    @staticmethod
    async def option_chain(
        instrument_key: str, expiry_date: date, developer: Developer
    ) -> list[OptionChain]:
        url = "https://api.upstox.com/v2/option/chain"
        headers = {
            "Authorization": f"Bearer {await TokenRepository.get_token(developer)}"
        }

        try:
            response = await api_client.get_json(
                url,
                params={
                    "instrument_key": instrument_key,
                    "expiry_date": expiry_date.isoformat(),
                },
                headers=headers,
            )

            data = [OptionChain.model_validate(item) for item in response["data"]]
            if data:
                sorted_list = sorted(data, key=lambda x: x.strike_price)
                return sorted_list
            else:
                raise NotFoundException("No valid option chain found")

        except AppException as e:
            msg = (
                f"[option_chain] Error fetching option chain: {e} for {instrument_key}"
            )
            raise NotFoundException(msg)

    @staticmethod
    async def option_contract(instrument_key: str) -> list[ContractModel]:
        url = "https://api.upstox.com/v2/option/contract"
        headers = {
            "Authorization": f"Bearer {await TokenRepository.get_token(Developer.ANKIT)}"
        }

        try:
            response = await api_client.get_json(
                url,
                params={"instrument_key": instrument_key},
                headers=headers,
            )

            data: list[ContractModel] = [
                ContractModel.model_validate(item) for item in response["data"]
            ]
            if data:
                sorted_list = sorted(data, key=lambda x: x.expiry)
                distinct_expiry_objects = list(
                    {obj.expiry: obj for obj in sorted_list}.values()
                )
                return distinct_expiry_objects
            else:
                msg = f"[option_contract] No valid option contracts found for {instrument_key}"
                raise NotFoundException(msg)

        except AppException as e:
            msg = f"[option_contract] Error fetching option contracts: {e} for {instrument_key}"
            raise NotFoundException(msg)
