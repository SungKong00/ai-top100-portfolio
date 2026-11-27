"""Synthetic arithmetic conversation, with waits persisted by DBOS."""
from agent.contracts import Reply, Status
from agent.durable import DurableService


def number(text):
    try:
        value = int(text)
    except ValueError:
        return None
    return value if -1_000_000 <= value <= 1_000_000 else None


async def conversation(service, session, initial):
    first = None
    blocked = bool(initial and (initial.get('blocked') or initial.get('status') == 'active'
                                or initial.get('workflow') != 'practice-sum-v1'))
    if initial and initial.get('status') == 'waiting':
        first = initial.get('data', {}).get('first')
    while True:
        incoming = await service.receive()
        if not await service.admit(incoming):
            reply = Reply(Status.FAILED, '응답 시간이 만료되었습니다.')
        elif blocked:
            reply = Reply(Status.UNKNOWN, '이전 실행 기록을 확인해야 합니다.')
        elif first is None:
            first = number(incoming.message.text)
            reply = Reply(Status.WAITING, '[연습] 첫 번째 정수를 보내주세요. 범위: ±1,000,000'
                          if first is None else '[연습] 두 번째 정수를 보내주세요. 취소도 가능합니다.')
        elif incoming.message.text == '취소':
            first = None
            reply = Reply(Status.COMPLETED, '[연습] 계산을 취소했습니다.')
        else:
            second = number(incoming.message.text)
            if second is None:
                reply = Reply(Status.WAITING, '[연습] 두 번째 정수 또는 취소를 보내주세요.')
            else:
                total, first = first + second, None
                reply = Reply(Status.COMPLETED, f'[연습] 합계 {total} · {"짝수" if total % 2 == 0 else "홀수"}')
        await service.publish(incoming, reply, {'first': first})


def configure_practice(store):
    return DurableService(store, conversation, version='practice-sum-v2')
