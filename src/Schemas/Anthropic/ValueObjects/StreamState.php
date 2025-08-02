<?php

namespace Prism\Bedrock\Schemas\Anthropic\ValueObjects;

class StreamState
{
    /**
     * @param  array<int, array<string, mixed>>  $toolCalls
     * @param  array<string, int>  $usage
     */
    public function __construct(
        protected string $model = '',
        protected string $requestId = '',
        protected string $text = '',
        protected array $toolCalls = [],
        protected string $stopReason = '',
        protected ?array $usage = [],
        protected ?string $tempContentBlockType = null,
        protected ?int $tempContentBlockIndex = null,
    ) {}

    public function model(): string
    {
        return $this->model;
    }

    public function setModel(string $model): self
    {
        $this->model = $model;
        return $this;
    }

    public function requestId(): string
    {
        return $this->requestId;
    }

    public function setRequestId(string $requestId): self
    {
        $this->requestId = $requestId;
        return $this;
    }

    public function text(): string
    {
        return $this->text;
    }

    public function setText(string $text): self
    {
        $this->text = $text;
        return $this;
    }

    public function appendText(string $text): self
    {
        $this->text .= $text;
        return $this;
    }

    /**
     * @return array<int, array<string, mixed>>
     */
    public function toolCalls(): array
    {
        return $this->toolCalls;
    }

    public function hasToolCalls(): bool
    {
        return ! empty($this->toolCalls);
    }

    public function addToolCall(int $index, array $toolCall): self
    {
        $this->toolCalls[$index] = $toolCall;
        return $this;
    }

    public function appendToolCallInput(int $index, string $input): self
    {
        if (isset($this->toolCalls[$index])) {
            $this->toolCalls[$index]['input'] = ($this->toolCalls[$index]['input'] ?? '') . $input;
        }
        return $this;
    }

    public function stopReason(): string
    {
        return $this->stopReason;
    }

    public function setStopReason(string $stopReason): self
    {
        $this->stopReason = $stopReason;
        return $this;
    }

    /**
     * @return array<string, int>|null
     */
    public function usage(): ?array
    {
        return $this->usage;
    }

    /**
     * @param array<string, int> $usage
     */
    public function setUsage(array $usage): self
    {
        $this->usage = $usage;
        return $this;
    }

    public function tempContentBlockType(): ?string
    {
        return $this->tempContentBlockType;
    }

    public function setTempContentBlockType(?string $type): self
    {
        $this->tempContentBlockType = $type;
        return $this;
    }

    public function tempContentBlockIndex(): ?int
    {
        return $this->tempContentBlockIndex;
    }

    public function setTempContentBlockIndex(?int $index): self
    {
        $this->tempContentBlockIndex = $index;
        return $this;
    }

    public function isToolUseFinish(): bool
    {
        return $this->stopReason === 'tool_use' && $this->hasToolCalls();
    }
}
