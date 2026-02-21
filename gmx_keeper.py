import asyncio
import json
import logging
import os
import websockets
from websockets.exceptions import ConnectionClosed
from web3 import AsyncWeb3
from eth_account import Account

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("GMX_Keeper")

# Environment Variables
WSS_ENDPOINTS = [
    "wss://arbitrum-one-rpc.publicnode.com",
    "wss://endpoints.omniatech.io/v1/arbitrum/one/public",
    "wss://arbitrum-rpc.publicnode.com"
]
PRIMARY_RPC = os.getenv("PRIMARY_RPC", "https://arb1.arbitrum.io/rpc")
PRIVATE_KEY = os.getenv("PRIVATE_KEY")
WALLET_ADDRESS = os.getenv("WALLET_ADDRESS")

if not PRIVATE_KEY or not WALLET_ADDRESS:
    logger.warning("PRIVATE_KEY or WALLET_ADDRESS not found in .env. Transactions cannot be sent.")

# Web3 Setup
w3 = AsyncWeb3(AsyncWeb3.AsyncHTTPProvider(PRIMARY_RPC))

# GMX V2 Contracts & ABIs
GMX_ROUTER_ADDRESS = "0x7C68C7866A64FA2160F78EEaE12217FFbf871fa8"
ORDER_CREATED_TOPIC = "0x4b7bdcb090b8ff4ebfc1fa77be312151d3840af7dd9bc289b5cfa59bd13cb0ed"

EXCHANGE_ROUTER_ABI = [
    {
        "inputs": [
            {"internalType": "bytes32", "name": "key", "type": "bytes32"},
            {
                "components": [
                    {"internalType": "address[]", "name": "signers", "type": "address[]"},
                    {
                        "components": [
                            {"internalType": "address", "name": "token", "type": "address"},
                            {"internalType": "uint256", "name": "min", "type": "uint256"},
                            {"internalType": "uint256", "name": "max", "type": "uint256"},
                            {"internalType": "uint256", "name": "maxSecs", "type": "uint256"},
                            {"internalType": "uint256", "name": "maxFluctuation", "type": "uint256"}
                        ],
                        "internalType": "struct OracleUtils.RealtimeFeedParams[]",
                        "name": "realtimeFeeds",
                        "type": "tuple[]"
                    },
                    {"internalType": "bytes[]", "name": "signatures", "type": "bytes[]"}
                ],
                "internalType": "struct OracleUtils.SetPricesParams",
                "name": "oracleParams",
                "type": "tuple"
            }
        ],
        "name": "executeOrder",
        "outputs": [],
        "stateMutability": "nonpayable",
        "type": "function"
    }
]

router_contract = w3.eth.contract(address=w3.to_checksum_address(GMX_ROUTER_ADDRESS), abi=EXCHANGE_ROUTER_ABI)

# Set default account if available
if PRIVATE_KEY:
    account = Account.from_key(PRIVATE_KEY)
    w3.eth.default_account = account.address

async def execute_order(order_key: str):
    """
    Executes a pending GMX V2 order.
    
    IMPORTANT: GMX V2 requires real-time Oracle feed prices to be signed and submitted 
    along with the execution transaction. 
    
    In the next phase, we MUST implement Chainlink Data Streams to fetch these prices.
    Until then, this is a skeleton implementation.
    """
    logger.info(f"⚡ [GMX Keeper] Preparing to execute order: {order_key}")
    
    if not PRIVATE_KEY:
        logger.error("Cannot execute: PRIVATE_KEY not configured.")
        return

    try:
        # 1. Fetch Oracle Prices (To be implemented with Chainlink Data Streams)
        logger.info("[TODO] Fetching Chainlink Data Stream real-time prices...")
        mock_oracle_params = (
            [], # signers
            [], # realtimeFeeds
            []  # signatures
        )

        # 2. Build Transaction
        nonce = await w3.eth.get_transaction_count(WALLET_ADDRESS)
        
        # Build transaction object for executeOrder
        tx = await router_contract.functions.executeOrder(
            w3.to_bytes(hexstr=order_key),
            mock_oracle_params
        ).build_transaction({
            'from': WALLET_ADDRESS,
            'nonce': nonce,
            # Basic gas parameters - should be dynamic in production
            'gas': 3000000, 
            'maxFeePerGas': await w3.eth.gas_price,
            'maxPriorityFeePerGas': w3.to_wei('0.1', 'gwei')
        })

        # 3. Sign & Send
        # signed_tx = account.sign_transaction(tx)
        # tx_hash = await w3.eth.send_raw_transaction(signed_tx.rawTransaction)
        # logger.info(f"✅ TX Submitted: {w3.to_hex(tx_hash)}")
        
        logger.info("Mock Execution TX Built Successfully. Waiting for Oracle integration.")
        
    except Exception as e:
        logger.error(f"Error during order execution: {e}")

async def subscribe_to_gmx_events():
    backoff = 1
    max_backoff = 60
    endpoint_index = 0

    while True:
        wss_url = WSS_ENDPOINTS[endpoint_index]
        try:
            logger.info(f"Connecting to WSS endpoint: {wss_url}")
            async with websockets.connect(wss_url) as ws:
                logger.info("Connected successfully. Subscribing to GMX V2 OrderCreated events...")
                
                # Subscription payload
                subscribe_payload = {
                    "id": 1,
                    "method": "eth_subscribe",
                    "params": [
                        "logs",
                        {
                            "address": GMX_ROUTER_ADDRESS,
                            "topics": [ORDER_CREATED_TOPIC]
                        }
                    ]
                }
                
                await ws.send(json.dumps(subscribe_payload))
                subscription_response = await ws.recv()
                
                response_data = json.loads(subscription_response)
                if "result" in response_data:
                    logger.info(f"Subscription successful. Subscription ID: {response_data['result']}")
                else:
                    logger.error(f"Failed to subscribe: {subscription_response}")
                    continue

                # Reset backoff on successful connection and subscription
                backoff = 1

                # Listening loop
                while True:
                    message = await ws.recv()
                    event = json.loads(message)
                    
                    if "method" in event and event["method"] == "eth_subscription":
                        params = event.get("params", {})
                        result = params.get("result", {})
                        
                        tx_hash = result.get("transactionHash", "Unknown")
                        topics = result.get("topics", [])
                        data = result.get("data", "")
                        
                        # In GMX V2 OrderCreated events, the order key is typically the first topic 
                        # after the event signature, or encoded in the data.
                        # Following the standard GMX event structure, if it's an indexed parameter, it's in topics:
                        order_key = None
                        if len(topics) > 1:
                            order_key = topics[1] # Assumes order key is the first indexed topic
                        elif len(data) >= 66: # If not indexed, it might be the first 32 bytes of data
                            order_key = "0x" + data[2:66]
                            
                        if order_key:
                            logger.info(f"🚀 Order Detected! TX: {tx_hash} | Key: {order_key}")
                            # Trigger execution in background
                            asyncio.create_task(execute_order(order_key))
                        else:
                            logger.warning(f"Order event detected but could not extract key. TX: {tx_hash}")

        except ConnectionClosed as e:
            logger.warning(f"WebSocket connection closed: {e}. Reconnecting in {backoff} seconds...")
        except Exception as e:
            logger.error(f"WebSocket error occurred: {e}. Reconnecting in {backoff} seconds...")
        
        # Rotate endpoint on failure
        endpoint_index = (endpoint_index + 1) % len(WSS_ENDPOINTS)
        logger.info(f"Switching to next WSS endpoint: {WSS_ENDPOINTS[endpoint_index]}")

        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, max_backoff)

if __name__ == "__main__":
    logger.info("Starting GMX V2 Keeper Bot...")
    try:
        asyncio.run(subscribe_to_gmx_events())
    except KeyboardInterrupt:
        logger.info("GMX V2 Keeper Bot stopped by user.")
