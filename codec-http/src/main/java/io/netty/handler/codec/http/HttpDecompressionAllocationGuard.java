/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.handler.codec.http;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.compression.DecompressionException;
import io.netty.util.ReferenceCountUtil;

final class HttpDecompressionAllocationGuard extends ChannelInboundHandlerAdapter {

    private final int maxAllocation;
    private long decompressedBytes;
    private boolean exceeded;

    HttpDecompressionAllocationGuard(int maxAllocation) {
        this.maxAllocation = maxAllocation;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        if (maxAllocation > 0 && msg instanceof ByteBuf) {
            if (exceeded) {
                ReferenceCountUtil.release(msg);
                return;
            }
            decompressedBytes += ((ByteBuf) msg).readableBytes();
            if (decompressedBytes > maxAllocation) {
                exceeded = true;
                ReferenceCountUtil.release(msg);
                throw new DecompressionException(
                        "Decompression buffer has exceeded maximum size: " + maxAllocation + " bytes");
            }
        }
        ctx.fireChannelRead(msg);
    }
}
