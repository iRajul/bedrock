<?php

namespace Prism\Bedrock\Contracts;

use Generator;
use Illuminate\Http\Client\PendingRequest;
use Prism\Bedrock\Bedrock;
use Prism\Prism\Text\Chunk;
use Prism\Prism\Text\Request;

abstract class BedrockStreamHandler
{
    public function __construct(
        protected Bedrock $provider,
        protected PendingRequest $client
    ) {}

    /**
     * @return Generator<Chunk>
     */
    abstract public function handle(Request $request): Generator;
}
