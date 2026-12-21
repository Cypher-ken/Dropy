from django.urls import path
from .consumers import DropConsumer

websocket_urlpatterns = [
    path('ws/drop/', DropConsumer.as_asgi()),
]