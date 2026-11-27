"""Channel-independent, verified display data and bounded layout choices."""
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field


class DisplayModel(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True)


class TextBlock(DisplayModel):
    kind: Literal['text'] = 'text'
    text: str = Field(min_length=1)


class FactBlock(DisplayModel):
    kind: Literal['fact'] = 'fact'
    label: str = Field(min_length=1)
    value: str = Field(min_length=1)


Block = Annotated[TextBlock | FactBlock, Field(discriminator='kind')]


class Display(DisplayModel):
    blocks: tuple[Block, ...] = ()

    @classmethod
    def prose(cls, text: str):
        return cls(blocks=(TextBlock(text=text),)) if text else cls()

    @property
    def text(self):
        return '\n'.join(b.text if isinstance(b, TextBlock) else f'{b.label}: {b.value}' for b in self.blocks)

    def then(self, other: 'Display'):
        return Display(blocks=self.blocks + other.blocks)


class LayoutChoice(DisplayModel):
    layout: Literal['text', 'facts', 'list']
    order: list[int]


class Interaction(DisplayModel):
    label: str
    message: str


class Presentation(DisplayModel):
    version: Literal[1] = 1
    display: Display
    purpose: Literal['message', 'confirmation', 'result'] = 'message'
    layout: Literal['text', 'facts', 'list'] = 'text'
    actions: tuple[Interaction, ...] = ()

    @property
    def text(self):
        if self.layout == 'list':
            return '\n'.join(b.text if isinstance(b, TextBlock) else f'• {b.label}: {b.value}'
                             for b in self.display.blocks)
        return self.display.text


def layouts(display: Display) -> tuple[str, ...]:
    facts = [b for b in display.blocks if isinstance(b, FactBlock)]
    if len(facts) < 2:
        return ('text',)
    return ('text', 'facts', 'list') if len(facts) <= 5 else ('text', 'facts')


def apply_choice(presentation: Presentation, choice: LayoutChoice) -> Presentation:
    blocks = presentation.display.blocks
    if choice.layout not in layouts(presentation.display) or sorted(choice.order) != list(range(len(blocks))):
        raise ValueError('invalid_display_choice')
    # Models reference immutable facts; they cannot rewrite or omit any of them.
    return presentation.model_copy(update={'layout': choice.layout,
        'display': Display(blocks=tuple(blocks[i] for i in choice.order))})
