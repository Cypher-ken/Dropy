import json
import random
import re
import uuid
from urllib.parse import parse_qs
from channels.generic.websocket import AsyncWebsocketConsumer

# { room_code: { peer_id: { 'info': ..., 'channel_name': ... } } }
ROOM_PEERS = {}

ADJECTIVES = ['Swift', 'Bright', 'Calm', 'Cool', 'Rapid', 'Sharp', 'Silent']
NOUNS = ['Falcon', 'Laptop', 'Phone', 'Node', 'Rocket', 'Spark', 'Wave']


def sanitize_room(raw_room):
    cleaned = re.sub(r'[^a-zA-Z0-9_-]', '', (raw_room or '').upper())
    return cleaned[:16] or 'DEFAULT'


class DropConsumer(AsyncWebsocketConsumer):
    async def connect(self):
        query_string = self.scope.get('query_string', b'').decode('utf-8', errors='ignore')
        params = parse_qs(query_string)
        requested_room = params.get('room', ['DEFAULT'])[0]

        self.room_code = sanitize_room(requested_room)
        self.room_group_name = f'local_drop_room_{self.room_code}'
        self.peer_id = str(uuid.uuid4())[:8]

        headers = dict(self.scope.get('headers', []))
        ua = headers.get(b'user-agent', b'').decode('utf-8', errors='ignore').lower()
        os_name = 'Device'
        if 'windows' in ua:
            os_name = 'Windows PC'
        elif 'iphone' in ua:
            os_name = 'iPhone'
        elif 'android' in ua:
            os_name = 'Android'
        elif 'macintosh' in ua or 'mac os' in ua:
            os_name = 'Mac'
        elif 'linux' in ua:
            os_name = 'Linux PC'

        alias = f'{random.choice(ADJECTIVES)} {random.choice(NOUNS)}'
        self.peer_info = {
            'id': self.peer_id,
            'name': alias,
            'os': os_name,
            'room': self.room_code,
        }

        room_registry = ROOM_PEERS.setdefault(self.room_code, {})
        room_registry[self.peer_id] = {
            'info': self.peer_info,
            'channel_name': self.channel_name,
        }

        await self.channel_layer.group_add(self.room_group_name, self.channel_name)
        await self.accept()

        await self.send(text_data=json.dumps({
            'type': 'welcome',
            'self': self.peer_info,
            'room': self.room_code,
        }))

        await self.broadcast_peers()

    async def disconnect(self, close_code):
        room_registry = ROOM_PEERS.get(self.room_code)
        if room_registry and self.peer_id in room_registry:
            del room_registry[self.peer_id]
            if not room_registry:
                del ROOM_PEERS[self.room_code]

        await self.channel_layer.group_discard(self.room_group_name, self.channel_name)
        await self.broadcast_peers()

    async def receive(self, text_data):
        if len(text_data) > 65536:
            return

        try:
            data = json.loads(text_data)
        except json.JSONDecodeError:
            return

        msg_type = data.get('type')
        if msg_type not in {'offer', 'answer', 'candidate'}:
            return

        target_id = data.get('target')
        room_registry = ROOM_PEERS.get(self.room_code, {})

        if target_id and target_id != self.peer_id and target_id in room_registry:
            target_channel = room_registry[target_id]['channel_name']
            payload = {
                'type': msg_type,
                'sender': self.peer_id,
            }
            if 'offer' in data:
                payload['offer'] = data['offer']
            if 'answer' in data:
                payload['answer'] = data['answer']
            if 'candidate' in data:
                payload['candidate'] = data['candidate']

            await self.channel_layer.send(target_channel, {
                'type': 'signal_message',
                'payload': payload,
            })

    async def broadcast_peers(self):
        room_registry = ROOM_PEERS.get(self.room_code, {})
        peers_list = [p['info'] for p in room_registry.values()]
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