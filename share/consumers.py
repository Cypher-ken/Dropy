import json
import uuid
import random
from channels.generic.websocket import AsyncWebsocketConsumer

# Simple in-memory registry of connected devices for single-process local use
CONNECTED_PEERS = {}

ADJECTIVES = ["Swift", "Bright", "Calm", "Cool", "Rapid", "Sharp", "Silent"]
NOUNS = ["Falcon", "Laptop", "Phone", "Node", "Rocket", "Spark", "Wave"]

class DropConsumer(AsyncWebsocketConsumer):
    async def connect(self):
        self.peer_id = str(uuid.uuid4())[:8]
        self.room_group_name = 'local_drop_room'
        
        # Parse a friendly device name from User-Agent or generate one
        headers = dict(self.scope.get('headers', []))
        ua = headers.get(b'user-agent', b'').decode('utf-8', errors='ignore').lower()
        os_name = "Device"
        if "windows" in ua:
            os_name = "Windows PC"
        elif "iphone" in ua:
            os_name = "iPhone"
        elif "android" in ua:
            os_name = "Android"
        elif "macintosh" in ua or "mac os" in ua:
            os_name = "Mac"
        elif "linux" in ua:
            os_name = "Linux PC"

        alias = f"{random.choice(ADJECTIVES)} {random.choice(NOUNS)}"
        self.peer_info = {
            'id': self.peer_id,
            'name': alias,
            'os': os_name,
        }

        CONNECTED_PEERS[self.peer_id] = {
            'info': self.peer_info,
            'channel_name': self.channel_name,
        }

        await self.channel_layer.group_add(self.room_group_name, self.channel_name)
        await self.accept()

        # Tell this client who they are
        await self.send(text_data=json.dumps({
            'type': 'welcome',
            'self': self.peer_info,
        }))

        # Broadcast updated device list to everyone
        await self.broadcast_peers()

    async def disconnect(self, close_code):
        if self.peer_id in CONNECTED_PEERS:
            del CONNECTED_PEERS[self.peer_id]
        await self.channel_layer.group_discard(self.room_group_name, self.channel_name)
        await self.broadcast_peers()

    async def receive(self, text_data):
        data = json.loads(text_data)
        target_id = data.get('target')

        if target_id and target_id in CONNECTED_PEERS:
            target_channel = CONNECTED_PEERS[target_id]['channel_name']
            data['sender'] = self.peer_id
            await self.channel_layer.send(target_channel, {
                'type': 'signal_message',
                'payload': data,
            })

    async def broadcast_peers(self):
        peers_list = [p['info'] for p in CONNECTED_PEERS.values()]
        await self.channel_layer.group_send(self.room_group_name, {
            'type': 'peers_update',
            'peers': peers_list,
        })

    async def peers_update(self, event):
        await self.send(text_data=json.dumps({
            'type': 'peers',
            'peers': event['peers'],
        }))

    async def signal_message(self, event):
        await self.send(text_data=json.dumps(event['payload']))