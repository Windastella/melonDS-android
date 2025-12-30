package me.magnum.melonds.common.streaming

import java.nio.ByteBuffer
import java.nio.ByteOrder

object TopScreenStreamCapture {
    @Volatile
    var enabled = false

    @Volatile
    private var buffer: ByteBuffer? = null

    @Volatile
    private var width = 0

    @Volatile
    private var height = 0

    @Synchronized
    fun ensureBuffer(requiredWidth: Int, requiredHeight: Int): ByteBuffer {
        if (buffer == null || width != requiredWidth || height != requiredHeight) {
            val capacity = requiredWidth * requiredHeight * 4
            buffer = ByteBuffer.allocateDirect(capacity).order(ByteOrder.nativeOrder())
            width = requiredWidth
            height = requiredHeight
        }
        return buffer!!
    }

    fun getBuffer(): ByteBuffer? = buffer

    fun getWidth(): Int = width

    fun getHeight(): Int = height
}
