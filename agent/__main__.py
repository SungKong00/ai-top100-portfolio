"""Run the local practice workflow without external API credentials."""
import argparse
import asyncio
import json
import os
from uuid import uuid4

from .bootstrap import open_application
from .contracts import Message


async def run(args):
    async with open_application(args.state) as app:
        while True:
            try:
                value = await asyncio.to_thread(input)
            except EOFError:
                break
            if len(value) > 24_000:
                print(json.dumps({'error': 'input_too_large'}), flush=True)
                continue
            message = Message('local', str(uuid4()), args.session, args.session, value)
            reply = await app.service.handle(message)
            print(json.dumps({'status': reply.status, 'text': reply.text},
                             ensure_ascii=False), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state', default='.local/runtime/state.sqlite')
    parser.add_argument('--session', default='practice-user')
    args = parser.parse_args()
    os.umask(0o077)
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
