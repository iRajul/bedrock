<?php

namespace Prism\Bedrock\Schemas\Anthropic;

use Generator;
use Illuminate\Http\Client\Response;
use Illuminate\Support\Str;
use Prism\Bedrock\Contracts\BedrockStreamHandler;
use Prism\Bedrock\Schemas\Anthropic\ValueObjects\StreamState;
use Prism\Bedrock\Schemas\Converse\Maps\MessageMap;
use Prism\Bedrock\Schemas\Converse\Maps\ToolChoiceMap;
use Prism\Bedrock\Schemas\Converse\Maps\ToolMap;
use Prism\Prism\Concerns\CallsTools;
use Prism\Prism\Enums\ChunkType;
use Prism\Prism\Enums\FinishReason;
use Prism\Prism\Exceptions\PrismChunkDecodeException;
use Prism\Prism\Exceptions\PrismException;
use Prism\Prism\Text\Chunk;
use Prism\Prism\Text\Request;
use Prism\Prism\ValueObjects\Messages\AssistantMessage;
use Prism\Prism\ValueObjects\Messages\ToolResultMessage;
use Prism\Prism\ValueObjects\Meta;
use Prism\Prism\ValueObjects\ToolCall;
use Prism\Prism\ValueObjects\ToolResult;
use Prism\Prism\ValueObjects\Usage;
use Psr\Http\Message\StreamInterface;
use Throwable;


class AnthropicStreamHandler extends BedrockStreamHandler
{
    use CallsTools;

    protected StreamState $state;

    public function __construct(mixed ...$args)
    {
        parent::__construct(...$args);
        $this->state = new StreamState();
    }

    /**
     * @return Generator<Chunk>
     */
    public function handle(Request $request): Generator
    {

        
        $response = $this->sendRequest($request);

        
        yield from $this->processStream($response, $request);

    }

    protected function sendRequest(Request $request): Response
    {
        $payload = $this->buildPayload($request);
        
        try {
            $response = $this->client->post(
                'converse-stream',
                $payload
            );
            
            return $response;
        } catch (Throwable $e) {
            throw PrismException::providerRequestError($request->model(), $e);
        }
    }

    /**
     * @return array<string, mixed>
     */
    protected function buildPayload(Request $request): array
    {
        return array_filter([
            'messages' => MessageMap::map($request->messages()),
            'inferenceConfig' => array_filter([
                'maxTokens' => $request->maxTokens(),
                'temperature' => $request->temperature(),
                'topP' => $request->topP(),
            ]),
            'system' => MessageMap::mapSystemMessages($request->systemPrompts()),
            'toolConfig' => $this->buildToolConfig($request),
        ], fn ($value): bool => $value !== null);
    }

    /**
     * @return array<string, mixed>|null
     */
    protected function buildToolConfig(Request $request): ?array
    {
        $tools = ToolMap::map($request->tools());
        $toolChoice = ToolChoiceMap::map($request->toolChoice());

        if (empty($tools) && $toolChoice === null) {
            return null;
        }

        return array_filter([
            'tools' => $tools,
            'toolChoice' => $toolChoice,
        ]);
    }

    /**
     * @return Generator<Chunk>
     */
    protected function processStream(Response $response, Request $request, int $depth = 0): Generator
    {

        $chunkCount = 0;
        
        while (! $response->getBody()->eof()) {
            $data = $this->parseNextDataLine($response->getBody());

            if ($data === null) {
                continue;
            }
            
            $chunkCount++;


            $outcome = $this->processChunk($data, $response, $request, $depth);

            if ($outcome instanceof Generator) {

                yield from $outcome;
            } elseif ($outcome instanceof Chunk) {

                yield $outcome;
            } else {

            }
        }
        

    }

    protected function parseNextDataLine(StreamInterface $stream): ?array
    {
        while (! $stream->eof()) {
            $event = $this->parseEventStreamMessage($stream);
            
            if ($event === null) {
                continue;
            }
            

            
            // Only process events with JSON payload
            if (isset($event['payload']) && is_array($event['payload'])) {
                // Add event type to payload for processing
                $event['payload']['_event_type'] = $event['event_type'] ?? 'unknown';
                return $event['payload'];
            }
        }


        return null;
    }
    
    /**
     * Parse Amazon EventStream binary format
     * Format: [total_length][headers_length][prelude_crc][headers][payload][message_crc]
     */
    protected function parseEventStreamMessage(StreamInterface $stream): ?array
    {
        if ($stream->eof()) {
            return null;
        }
        
        // Read total message length (4 bytes, big-endian)
        $lengthBytes = $stream->read(4);
        if (strlen($lengthBytes) < 4) {
            return null;
        }
        
        $totalLength = unpack('N', $lengthBytes)[1];

        
        if ($totalLength < 12) { // Minimum message size
            return null;
        }
        
        // Read the rest of the message
        $remainingBytes = $stream->read($totalLength - 4);
        if (strlen($remainingBytes) < $totalLength - 4) {
            return null;
        }
        
        // Parse headers length (4 bytes)
        $headersLength = unpack('N', substr($remainingBytes, 0, 4))[1];
        
        // Skip prelude CRC (4 bytes)
        $headerStart = 8;
        
        // Parse headers
        $headers = [];
        $headerPos = $headerStart;
        $headerEnd = $headerStart + $headersLength;
        
        while ($headerPos < $headerEnd) {
            // Header name length (1 byte)
            $nameLength = ord($remainingBytes[$headerPos]);
            $headerPos++;
            
            // Header name
            $name = substr($remainingBytes, $headerPos, $nameLength);
            $headerPos += $nameLength;
            
            // Header value type (1 byte) - 7 = string
            $valueType = ord($remainingBytes[$headerPos]);
            $headerPos++;
            
            // Header value length (2 bytes, big-endian)
            $valueLength = unpack('n', substr($remainingBytes, $headerPos, 2))[1];
            $headerPos += 2;
            
            // Header value
            $value = substr($remainingBytes, $headerPos, $valueLength);
            $headerPos += $valueLength;
            
            $headers[$name] = $value;
        }
        
        // Extract payload (skip message CRC at the end)
        $payloadStart = $headerEnd;
        $payloadLength = $totalLength - $payloadStart - 4 - 4; // subtract headers and CRCs
        $payload = substr($remainingBytes, $payloadStart, $payloadLength);
        
        // Parse JSON payload if it's an event
        $eventType = $headers[':event-type'] ?? null;
        $messageType = $headers[':message-type'] ?? null;
        
        if ($messageType === 'event' && !empty($payload)) {
            try {
                $jsonPayload = json_decode($payload, true, 512, JSON_THROW_ON_ERROR);
                return [
                    'event_type' => $eventType,
                    'headers' => $headers,
                    'payload' => $jsonPayload
                ];
            } catch (Throwable $e) {

            }
        }
        
        return [
            'event_type' => $eventType,
            'headers' => $headers,
            'payload' => $payload
        ];
    }

    /**
     * @param array<string, mixed> $chunk
     */
    protected function processChunk(array $chunk, Response $response, Request $request, int $depth): Generator|Chunk|null
    {
        // Get event type from the added _event_type key
        $chunkType = $chunk['_event_type'] ?? null;
        

        
        return match ($chunkType) {
            'messageStart' => $this->handleMessageStart($response, $chunk),
            'contentBlockStart' => $this->handleContentBlockStart($chunk),
            'contentBlockDelta' => $this->handleContentBlockDelta($chunk),
            'contentBlockStop' => $this->handleContentBlockStop(),
            'messageStop' => $this->handleMessageStop($response, $request, $depth, $chunk),
            'metadata' => $this->handleMetadata($chunk),
            default => (function() use ($chunk) {

                return null;
            })()
        };
    }

    /**
     * @param array<string, mixed> $chunk
     */
    protected function handleMessageStart(Response $response, array $chunk): Chunk
    {
        // AWS Bedrock ConverseStream messageStart format
        $this->state
            ->setModel('')  // Model info not in messageStart for Bedrock
            ->setRequestId('')  // Request ID not in messageStart for Bedrock
            ->setUsage([]);

        return new Chunk(
            text: '',
            finishReason: null,
            meta: new Meta(
                id: $this->state->requestId(),
                model: $this->state->model(),
            ),
            chunkType: ChunkType::Meta
        );
    }

    /**
     * @param array<string, mixed> $chunk
     */
    protected function handleContentBlockStart(array $chunk): ?Chunk
    {
        // AWS Bedrock ConverseStream contentBlockStart format
        $blockIndex = data_get($chunk, 'contentBlockIndex');
        
        // Check if this is a tool use block
        $toolUse = data_get($chunk, 'start.toolUse');
        $blockType = $toolUse ? 'toolUse' : 'text';

        $this->state
            ->setTempContentBlockIndex($blockIndex)
            ->setTempContentBlockType($blockType);

        if ($blockType === 'toolUse' && $toolUse) {
            $this->state->addToolCall($blockIndex, [
                'id' => data_get($toolUse, 'toolUseId'),
                'name' => data_get($toolUse, 'name'),
                'input' => '',
            ]);

        }

        return null;
    }

    /**
     * @param array<string, mixed> $chunk
     */
    protected function handleContentBlockDelta(array $chunk): ?Chunk
    {
        // AWS Bedrock ConverseStream format: {"contentBlockIndex":0,"delta":{"text":"Hello"}}
        $blockIndex = data_get($chunk, 'contentBlockIndex');
        $delta = data_get($chunk, 'delta', []);
        
        // Update state with current block info
        $this->state->setTempContentBlockIndex($blockIndex);

        
        // Handle text delta
        if (isset($delta['text'])) {

            return $this->handleTextDelta($chunk);
        }
        
        // Handle tool input delta (for tool calls)
        if (isset($delta['toolUse']['input'])) {

            return $this->handleToolInputDelta($chunk, $blockIndex);
        }


        return null;
    }

    /**
     * @param array<string, mixed> $chunk
     */
    protected function handleTextDelta(array $chunk): ?Chunk
    {
        // AWS Bedrock ConverseStream format: {"contentBlockIndex":0,"delta":{"text":"Hello"}}
        $textDelta = data_get($chunk, 'delta.text', '');

        if ($textDelta !== '' && $textDelta !== '0') {
            $this->state->appendText($textDelta);

            return new Chunk(
                text: $textDelta,
                finishReason: null,
                chunkType: ChunkType::Text,
            );
        }

        return null;
    }

    /**
     * @param array<string, mixed> $chunk
     */
    protected function handleToolInputDelta(array $chunk, ?int $blockIndex): ?Chunk
    {
        if ($blockIndex === null) {
            return null;
        }

        // AWS Bedrock ConverseStream format: {"contentBlockIndex":0,"delta":{"toolUse":{"input":"..."}}}
        $jsonDelta = data_get($chunk, 'delta.toolUse.input', '');

        if ($jsonDelta !== '') {
            $this->state->appendToolCallInput($blockIndex, $jsonDelta);
        }

        return null;
    }

    protected function handleContentBlockStop(): ?Chunk
    {
        $blockType = $this->state->tempContentBlockType();
        $blockIndex = $this->state->tempContentBlockIndex();

        if ($blockType === 'toolUse' && $blockIndex !== null && isset($this->state->toolCalls()[$blockIndex])) {
            $toolCallData = $this->state->toolCalls()[$blockIndex];
            $input = data_get($toolCallData, 'input');

            if ($input && is_string($input)) {
                $decodedInput = json_decode($input, true);
                $this->state->toolCalls()[$blockIndex]['input'] = $decodedInput;
            }

            $toolCall = new ToolCall(
                id: data_get($toolCallData, 'id'),
                name: data_get($toolCallData, 'name'),
                arguments: data_get($toolCallData, 'input', [])
            );

            return new Chunk(
                text: '',
                finishReason: null,
                toolCalls: [$toolCall],
                chunkType: ChunkType::ToolCall
            );
        }


        return null;
    }

    /**
     * @param array<string, mixed> $chunk
     */
    protected function handleMessageStop(Response $response, Request $request, int $depth, array $chunk): Generator|Chunk|null
    {
        // AWS Bedrock ConverseStream format: {"stopReason":"end_turn"}
        $stopReason = data_get($chunk, 'stopReason');
        $this->state->setStopReason($stopReason);

        if ($this->state->isToolUseFinish()) {
            return $this->handleToolUseFinish($request, $depth);
        }

        return new Chunk(
            text: '',
            finishReason: $this->mapFinishReason($stopReason),
            usage: new Usage(
                promptTokens: 0,  // Usage info comes in metadata event
                completionTokens: 0,
            ),
            chunkType: ChunkType::Meta
        );
    }

    protected function handleToolUseFinish(Request $request, int $depth): Generator
    {
        $mappedToolCalls = $this->mapToolCalls();

        yield new Chunk(
            text: '',
            finishReason: FinishReason::ToolCalls,
            toolCalls: $mappedToolCalls,
            chunkType: ChunkType::Meta
        );

        yield from $this->handleToolCalls($request, $mappedToolCalls, $depth);
    }

    /**
     * @param array<string, mixed> $chunk
     */
    protected function handleMetadata(array $chunk): ?Chunk
    {
        // AWS Bedrock ConverseStream metadata format: {"usage":{"inputTokens":10,"outputTokens":20}}
        $usage = data_get($chunk, 'usage', []);
        $metrics = data_get($chunk, 'metrics', []);
        
        if (!empty($usage)) {
            $this->state->setUsage($usage);
            
            return new Chunk(
                text: '',
                finishReason: null,
                usage: new Usage(
                    promptTokens: data_get($usage, 'inputTokens', 0),
                    completionTokens: data_get($usage, 'outputTokens', 0),
                ),
                chunkType: ChunkType::Meta
            );
        }
        
        // Handle metrics if present
        if (!empty($metrics)) {

        }
        
        return null;
    }

    /**
     * @return array<int, ToolCall>
     */
    protected function mapToolCalls(): array
    {
        return array_values(array_map(function (array $toolCall): ToolCall {
            $input = data_get($toolCall, 'input');

            if (is_string($input)) {
                $input = json_decode($input, true);
            }

            return new ToolCall(
                id: data_get($toolCall, 'id'),
                name: data_get($toolCall, 'name'),
                arguments: $input ?? []
            );
        }, $this->state->toolCalls()));
    }

    protected function mapFinishReason(?string $stopReason): ?FinishReason
    {
        return match ($stopReason) {
            'end_turn' => FinishReason::Stop,
            'max_tokens' => FinishReason::Length,
            'tool_use' => FinishReason::ToolCalls,
            default => null,
        };
    }

    /**
     * @param array<int, ToolCall> $toolCalls
     * @return Generator<Chunk>
     */
    protected function handleToolCalls(Request $request, array $toolCalls, int $depth): Generator
    {
        $toolResults = [];

        foreach ($toolCalls as $toolCall) {
            $tool = $this->resolveTool($toolCall->name, $request->tools());

            try {
                $result = call_user_func_array(
                    $tool->handle(...),
                    $toolCall->arguments()
                );

                $toolResult = new ToolResult(
                    toolCallId: $toolCall->id,
                    toolName: $toolCall->name,
                    args: $toolCall->arguments(),
                    result: $result
                );

                $toolResults[] = $toolResult;

                yield new Chunk(
                    text: '',
                    finishReason: null,
                    toolResults: [$toolResult],
                    chunkType: ChunkType::ToolResult
                );
            } catch (Throwable $e) {
                throw PrismException::toolCallFailed($toolCall, $e);
            }
        }

        $this->addMessagesToRequest($request, $toolResults);

        if ($depth < $request->maxSteps()) {
            yield from $this->handle($request);
        }
    }

    /**
     * @param array<ToolResult> $toolResults
     */
    protected function addMessagesToRequest(Request $request, array $toolResults): void
    {
        $assistantMessage = new AssistantMessage(
            $this->state->text(),
            $this->mapToolCalls()
        );

        $request->addMessage($assistantMessage);

        $toolResultMessage = new ToolResultMessage($toolResults);
        $request->addMessage($toolResultMessage);
    }
}
