import asyncio
import json
import logging
import os
import websockets
from websockets.exceptions import ConnectionClosed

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
GMX_ROUTER_ADDRESS = "0x7C68C7866A64FA2160F78EEaE12217FFbf871fa8"
ORDER_CREATED_TOPIC = "0x4b7bdcb090b8ff4ebfc1fa77be312151d3840af7dd9bc289b5cfa59bd13cb0ed"

async def execute_order(event_data):
    """
    Placeholder for execution logic.
    """
    tx_hash = event_data.get("transactionHash", "Unknown")
    logger.info(f"🚀 [GMX Keeper] Order Detected in Tx: {tx_hash}. Ready to execute!")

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
                        
                        # Extract relevant info
                        tx_hash = result.get("transactionHash", "Unknown")
                        block_number = result.get("blockNumber")
                        
                        if block_number:
                            # Convert hex block number to int
                            if isinstance(block_number, str) and block_number.startswith("0x"):
                                block_number = int(block_number, 16)
                        
                        # Trigger execution in background to avoid blocking event loop
                        asyncio.create_task(execute_order(result))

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
