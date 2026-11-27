"""DBOS ingress and external-effect boundary. No step DSL or session checkpointer."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
import json
import os
import time

import httpx
from dbos import DBOS, SetWorkflowID

from .contracts import (ActionBlocked, Actor, Limits, Message,
                        OutcomeUnknown, ReadFailed, Reply, Status, identity)


@dataclass
class Incoming:
    message: Message
    deadline: float
    received_at: float


def signature(name, arguments):
    return identity(name, json.dumps(arguments, sort_keys=True, allow_nan=False))


def transient(exc):
    return isinstance(exc, (TimeoutError, ConnectionError, httpx.TransportError, ReadFailed))


class RetryableWrite(TimeoutError):
    pass


class DeadlineElapsed(Exception):
    pass


class DurableService:
    """One configured bot per process; DBOS serializes each conversation's inbox.

    Recovered workflows may run on DBOS's event loop. The bridge keeps injected
    HTTP clients and application SQLite on their owning loop, including recovery.
    It does not schedule, checkpoint, or retry business steps.
    """
    def __init__(self, store, conversation, *, version, actions=None, actor_resolver=None,
                 limits=Limits()):
        if store.service is not None and not store.service.closed:
            raise ValueError('one_service_per_store_use_explicit_restart')
        self.store, self.conversation, self.version = store, conversation, version
        self.actions, self.actor_resolver = actions or {}, actor_resolver or (lambda m: Actor())
        self.limits = limits
        self.started = False
        self.closed = False
        self.loop = None
        self.tasks = set()
        self.inflight = 0
        self.slots = asyncio.Semaphore(limits.concurrent)
        self.start_lock = asyncio.Lock()
        self.db_path = str(store.path) + '.dbos.sqlite'
        descriptor = os.open(self.db_path, os.O_CREAT | os.O_WRONLY, 0o600)
        os.close(descriptor)
        os.chmod(self.db_path, 0o600)
        DBOS(config={'name': 'ai-top100-portfolio', 'system_database_url': 'sqlite:///' + self.db_path,
                     'application_version': 'bot-dbos-v1-' + version,
                     'log_level': 'ERROR', 'enable_otlp': False,
                     'notification_listener_polling_interval_sec': .05})

        @DBOS.workflow(name='conversation:' + version)
        async def conversation_workflow(session, initial):
            return await self.on_loop(self._conversation(session, initial))

        @DBOS.workflow(name='command:' + version)
        async def command_workflow(message, name, command_id, arguments, deadline, reconcile=False):
            return await self.on_loop(self._command(message, name, command_id, arguments, deadline, reconcile))

        @DBOS.step(name='read:' + version, retries_allowed=True, max_attempts=3,
                   interval_seconds=.05, should_retry=transient)
        async def read(message, name, command_id, arguments, deadline):
            action = self.actions[name]
            self.check_time(deadline)
            if not await action.guard(self.actor_resolver(message), arguments):
                raise ActionBlocked()
            async with asyncio.timeout(max(.001, deadline - time.time())):
                return self.receipt(await action.execute(arguments, command_id))

        @DBOS.step(name='authorize-write:' + version)
        async def authorize(message, name, arguments, deadline):
            self.check_time(deadline)
            return await self.actions[name].guard(self.actor_resolver(message), arguments)

        async def perform_write(message, name, command_id, arguments, deadline, reconcile):
            action = self.actions[name]
            prior = self.store.get('effect_intents', command_id)
            sig = signature(name, arguments)
            if prior and prior['signature'] != sig:
                raise ActionBlocked()
            if prior and prior.get('receipt'):
                return prior['receipt']
            # A pre-network intent is needed only where the external service cannot
            # deduplicate. The record deliberately survives a crash without a reply.
            if reconcile or (prior and action.recovery == 'manual'):
                if action.lookup is None:
                    raise OutcomeUnknown()
                async with asyncio.timeout(max(.001, deadline - time.time())):
                    receipt = await action.lookup(arguments, command_id)
                if receipt is None:
                    raise OutcomeUnknown()
                receipt = self.receipt(receipt)
            else:
                if action.recovery == 'idempotent' and time.time() >= deadline:
                    # Authorization may be a replay after a remote commit. A
                    # depleted budget cannot prove that no mutation happened.
                    raise OutcomeUnknown()
                self.check_time(deadline)
                if action.recovery == 'manual':
                    self.store.put('effect_intents', command_id, {'signature': sig, 'session': message.session})
                try:
                    async with asyncio.timeout(max(.001, deadline - time.time())):
                        receipt = self.receipt(await action.execute(arguments, command_id))
                except Exception as exc:
                    # Returning unknown is not a successful effect and never authorizes
                    # replay of a non-idempotent API. Later messages may query its ID.
                    if action.recovery == 'idempotent' and transient(exc):
                        raise RetryableWrite('idempotent_transport_failure') from None
                    if action.lookup is None:
                        raise OutcomeUnknown() from None
                    async with asyncio.timeout(max(.001, deadline - time.time())):
                        receipt = await action.lookup(arguments, command_id)
                    if receipt is None:
                        raise OutcomeUnknown() from None
                    receipt = self.receipt(receipt)
            if action.recovery == 'manual':
                self.store.put('effect_intents', command_id, {'signature': sig,
                               'session': message.session, 'receipt': receipt})
            return receipt

        @DBOS.step(name='write:' + version)
        async def write(*args):
            return await perform_write(*args)

        @DBOS.step(name='idempotent-write:' + version, retries_allowed=True,
                   max_attempts=3, interval_seconds=.05,
                   should_retry=lambda exc: isinstance(exc, RetryableWrite))
        async def idempotent_write(*args):
            return await perform_write(*args)

        self.workflow, self.command = conversation_workflow, command_workflow
        self.read, self.write, self.authorize = read, write, authorize
        self.idempotent_write = idempotent_write
        @DBOS.step(name='admit:' + version)
        async def admit(incoming):
            return time.time() < incoming.deadline
        self.admit = admit
        store.service = self

    @staticmethod
    def check_time(deadline):
        if time.time() >= deadline:
            raise DeadlineElapsed('business_deadline_elapsed')

    @staticmethod
    def receipt(value):
        if not isinstance(value, dict) or not value or len(json.dumps(value, allow_nan=False)) > 4000:
            raise OutcomeUnknown()
        return value

    async def on_loop(self, coroutine):
        if asyncio.get_running_loop() is self.loop:
            return await coroutine
        future = asyncio.run_coroutine_threadsafe(coroutine, self.loop)
        return await asyncio.wrap_future(future)

    async def start(self):
        async with self.start_lock:
            if not self.started:
                self.loop = asyncio.get_running_loop()
                await asyncio.to_thread(DBOS.launch)
                self.started = True

    async def close(self):
        if self.closed:
            return
        if self.started:
            # Let cancellation propagate while DBOS can still record shutdown.
            tasks = list(self.tasks)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        # DBOS 3.4 installs its shared executor as asyncio's default. Restore an
        # application-owned executor before destroying DBOS (also permits restart).
        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(thread_name_prefix='application'))
        await asyncio.to_thread(DBOS.destroy, destroy_registry=True)
        self.started = False
        self.closed = True

    def session_id(self, message):
        # Deliberately independent of model settings. A changed domain/workflow
        # version is rejected rather than silently reusing a prior approval.
        return 'conversation-' + message.session

    def check_identity(self, message):
        old = self.store.get('inbox_identity', message.key)
        fingerprint = identity(message.session, message.text)
        if old and old['fingerprint'] != fingerprint:
            raise ValueError('message_identity_conflict')
        if old is None:
            self.store.put('inbox_identity', message.key, {'fingerprint': fingerprint})

    async def register(self, message, *, deadline=None):
        """Durably deliver to DBOS before a gateway sequence is acknowledged."""
        self.check_identity(message)
        await self.start()
        workflow_id = self.session_id(message)
        status = await DBOS.get_workflow_status_async(workflow_id)
        if status and status.name != 'conversation:' + self.version:
            return Reply(Status.UNKNOWN, '이전 업무의 실행 버전을 확인해야 합니다.')
        legacy = self.store.get('requests', message.key)
        if legacy:
            if legacy.get('session') != message.session:
                raise ValueError('message_identity_conflict')
            return Reply(Status(legacy.get('result', 'unknown')),
                         legacy.get('reply', '이전 실행 기록을 확인해야 합니다.'))
        initial = self.store.get('sessions', message.session)
        if initial and any(row.get('session') == message.session and
                row.get('status') in {'running', 'queued', 'unknown'}
                for kind in ('requests', 'operations') for _, row in self.store.all(kind)):
            initial = {**initial, 'blocked': True}
        now = time.time()
        deadline = min(deadline, now + self.limits.seconds) if deadline is not None else now + self.limits.seconds
        with SetWorkflowID(workflow_id):
            await DBOS.start_workflow_async(self.workflow, message.session, initial)
        await DBOS.send_async(workflow_id, Incoming(message, deadline, now), topic='messages',
                              idempotency_key=message.key)
        return workflow_id

    async def expire(self, message):
        await self.register(message, deadline=time.time() - 1)

    async def handle(self, message, *, deadline=None):
        if self.inflight >= self.limits.pending:
            raise RuntimeError('ingress_overloaded')
        self.inflight += 1
        try:
            workflow_id = await self.register(message, deadline=deadline)
            if isinstance(workflow_id, Reply):
                return workflow_id
            seconds = min(self.limits.seconds, deadline - time.time()) if deadline else self.limits.seconds
            reply = await DBOS.get_event_async(workflow_id, 'reply:' + message.key,
                                               timeout_seconds=max(1, seconds + 2))
            return reply or Reply(Status.WAITING, '처리 결과를 확인 중입니다. 실행 요청을 반복하지 말고 결과를 확인해 주세요.')
        finally:
            self.inflight -= 1

    async def state(self, message):
        await self.start()
        workflow_id = 'conversation-' + message if isinstance(message, str) else self.session_id(message)
        return await DBOS.get_event_async(workflow_id, 'state', timeout_seconds=0)

    async def _conversation(self, session, initial):
        task = asyncio.current_task()
        self.tasks.add(task)
        try:
            await self.conversation(self, session, initial)
        finally:
            self.tasks.discard(task)

    async def _command(self, message, name, command_id, arguments, deadline, reconcile):
        if name not in self.actions:
            return {'status': 'denied'}
        action = self.actions[name]
        # Read-only compatibility for verified legacy receipts; never write a new
        # legacy operation/session/checkpoint. Interrupted legacy effects stay held.
        legacy = self.store.get('operations', command_id)
        if legacy:
            if legacy.get('signature') != signature(name, arguments):
                return {'status': 'denied'}
            if legacy.get('status') == 'completed':
                return {'status': 'completed', 'signature': legacy['signature'], 'receipt': legacy['receipt']}
            return {'status': 'unknown'}
        try:
            # Persist authorization before sending a mutation. Recovery must not
            # reject its receipt because the original mutation changed stock.
            if action.recovery != 'read' and not reconcile:
                try:
                    allowed = await self.authorize(message, name, arguments, deadline)
                except Exception:
                    return {'status': 'failed'}  # No mutation was entered.
                if not allowed:
                    raise ActionBlocked()
            write = self.idempotent_write if action.recovery == 'idempotent' else self.write
            receipt = (await self.read(message, name, command_id, arguments, deadline)
                       if action.recovery == 'read' else
                       await write(message, name, command_id, arguments, deadline, reconcile))
            return {'status': 'completed', 'signature': signature(name, arguments), 'receipt': receipt}
        except ActionBlocked:
            return {'status': 'denied'}
        except DeadlineElapsed:
            return {'status': 'failed'}
        except Exception:
            return {'status': 'failed' if action.recovery == 'read' else 'unknown'}

    async def execute(self, message, name, command_id, arguments, deadline, *, reconcile=False):
        evidence_id = identity(command_id, 'lookup', message.key) if reconcile else command_id
        with SetWorkflowID(evidence_id):
            result = await self.command(message, name, command_id, arguments, deadline, reconcile)
        if result['status'] == 'denied':
            raise ActionBlocked()
        if result['status'] == 'unknown':
            raise OutcomeUnknown()
        if result['status'] != 'completed':
            raise ReadFailed()
        return result['receipt'], evidence_id

    async def receive(self):
        while True:
            incoming = await DBOS.recv_async(topic='messages', timeout_seconds=86400)
            if incoming is not None:
                return incoming

    async def publish(self, incoming, reply, state):
        await DBOS.set_event_async('state', state)
        await DBOS.set_event_async('reply:' + incoming.message.key, reply)
