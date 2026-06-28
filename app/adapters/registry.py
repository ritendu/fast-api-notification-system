# app/adapters/registry.py
from app.models import Channel
from app.adapters.base import ProviderAdapter
from app.adapters.email_ses import SesEmailAdapter
from app.adapters.sms_twilio import TwilioSmsAdapter
from app.adapters.push_fcm import FcmPushAdapter


def build_registry() -> dict[str, ProviderAdapter]:
    return {
        Channel.EMAIL.value: SesEmailAdapter(),
        Channel.SMS.value: TwilioSmsAdapter(),
        Channel.PUSH.value: FcmPushAdapter(),
    }
