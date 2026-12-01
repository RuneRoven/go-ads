package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math"
)

// Single-symbol ADS commands on *Client: Read, Write, WriteRead, ReadState, ReadDeviceInfo.
// Cache-aware Session methods (ReadFromSymbol etc.) in sym_access.go call these.

// Read issues ADS Read (cmd 2) against the given index group/offset.
func (c *Client) Read(ctx context.Context, group uint32, offset uint32, length uint32) ([]byte, error) {
	return c.readOn(ctx, c.target, group, offset, length)
}

// readOn is Read addressed to target, such as another port of the same device.
func (c *Client) readOn(ctx context.Context, target AMSAddress, group uint32, offset uint32, length uint32) ([]byte, error) {
	var data []byte
	var err error
	request := new(bytes.Buffer)
	type readCommandPacket struct {
		Group  uint32
		Offset uint32
		Length uint32
	}
	content := readCommandPacket{
		group,
		offset,
		length,
	}

	err = binary.Write(request, binary.LittleEndian, content)
	if err != nil {
		return nil, newError(CodeFrameEncodeFailed, "Read", err)
	}

	// Try to send the request
	resp, err := c.sendRequestTo(ctx, target, CommandIDRead, request.Bytes())
	if err != nil {
		c.logger.Log(ctx, slog.LevelDebug, "send request failed", "error", err)
		return data, err
	}

	// Check the result error code
	type readResponse struct {
		Error  ReturnCode
		Length uint32
	}
	respBuff := bytes.NewBuffer(resp)
	response := &readResponse{}
	err = binary.Read(respBuff, binary.LittleEndian, response)
	if err != nil {
		return nil, newError(CodeFrameMalformed, "Read", err)
	}
	if response.Error > 0 {
		err = coded(CodeRequestRefused, "Read", response.Error)
		return data, err
	}
	// Body must hold the declared Length; reject undersized rather than pass a truncated
	// or padded payload through.
	if uint64(respBuff.Len()) < uint64(response.Length) {
		return nil, newError(CodeFrameMalformed, "Read", fmt.Errorf("declared length %d, body has %d bytes", response.Length, respBuff.Len()))
	}
	return respBuff.Next(int(response.Length)), nil
}

// Write issues ADS Write (cmd 3) to the PLC at the given index group/offset.
func (c *Client) Write(ctx context.Context, group uint32, offset uint32, data []byte) error {
	type writeCommandPacket struct {
		Group  uint32
		Offset uint32
		Length uint32
	}
	request := new(bytes.Buffer)
	writeRequest := writeCommandPacket{
		group,
		offset,
		uint32(len(data)),
	}

	err := binary.Write(request, binary.LittleEndian, writeRequest)
	if err != nil {
		return newError(CodeFrameEncodeFailed, "Write", err)
	}
	err = binary.Write(request, binary.LittleEndian, data)
	if err != nil {
		return newError(CodeFrameEncodeFailed, "Write", err)
	}

	// Try to send the request
	resp, err := c.sendRequest(ctx, CommandIDWrite, request.Bytes())
	if err != nil {
		c.logger.Log(ctx, slog.LevelDebug, "error during send request for write", "error", err)
		return err
	}
	respBuffer := bytes.NewBuffer(resp)
	var respCode ReturnCode
	// Check the result error code
	if err = binary.Read(respBuffer, binary.LittleEndian, &respCode); err != nil {
		return newError(CodeFrameMalformed, "Write", err)
	}
	if respCode > 0 {
		return coded(CodeRequestRefused, "Write", respCode)
	}

	return nil
}

// WriteRead issues ADS ReadWrite (cmd 9): writes send and reads back up to
// readLength bytes in a single round-trip.
func (c *Client) WriteRead(ctx context.Context, group uint32, offset uint32, readLength uint32, send []byte) ([]byte, error) {
	var data []byte
	var err error
	request := new(bytes.Buffer)
	type writeReadCommandPacket struct {
		Group       uint32
		Offset      uint32
		ReadLength  uint32
		WriteLength uint32
	}
	content := writeReadCommandPacket{
		group,
		offset,
		readLength,
		uint32(len(send)),
	}

	type readResponse struct {
		Error  ReturnCode
		Length uint32
	}

	err = binary.Write(request, binary.LittleEndian, content)
	if err != nil {
		return nil, newError(CodeFrameEncodeFailed, "WriteRead", err)
	}
	err = binary.Write(request, binary.LittleEndian, send)
	if err != nil {
		return nil, newError(CodeFrameEncodeFailed, "WriteRead", err)
	}

	// Try to send the request
	resp, err := c.sendRequest(ctx, CommandIDReadWrite, request.Bytes())
	if err != nil {
		return data, err
	}

	// Check the result error code
	respBuff := bytes.NewBuffer(resp)
	response := &readResponse{}
	if err = binary.Read(respBuff, binary.LittleEndian, response); err != nil {
		return nil, newError(CodeFrameMalformed, "WriteRead", err)
	}
	if response.Error > 0 {
		return nil, coded(CodeRequestRefused, "WriteRead", response.Error)
	}
	// validate body length against declared Length (same rationale as Read above).
	if uint64(respBuff.Len()) < uint64(response.Length) {
		return nil, newError(CodeFrameMalformed, "WriteRead", fmt.Errorf("declared length %d, body has %d bytes", response.Length, respBuff.Len()))
	}
	return respBuff.Next(int(response.Length)), nil
}

// States holds the ADS and device state returned by ReadState.
type States struct {
	ADSState    ADSState
	DeviceState uint16
}

// ReadState issues ADS ReadState (cmd 4) and returns the PLC's ADS+device state.
func (c *Client) ReadState(ctx context.Context) (States, error) {
	return c.readStateOn(ctx, c.target)
}

// ReadStateOnPort reads the ADS state of another port on the same device. The
// system service (PortSystemService) is the one that matters: it answers while the
// system is in CONFIG, when the runtime ports do not exist at all.
func (c *Client) ReadStateOnPort(ctx context.Context, port Port) (States, error) {
	target := c.target
	target.Port = uint16(port)
	return c.readStateOn(ctx, target)
}

func (c *Client) readStateOn(ctx context.Context, target AMSAddress) (States, error) {
	var response States
	var err error
	// Try to send the request
	resp, err := c.sendRequestTo(ctx, target, CommandIDReadState, []byte{})
	if err != nil {
		c.logger.Log(ctx, slog.LevelDebug, "error during read state", "error", err)
		return response, err
	}
	type readStateResponse struct {
		Error ReturnCode
		States
	}
	stateResponse := &readStateResponse{}
	buff := bytes.NewBuffer(resp)
	if err = binary.Read(buff, binary.LittleEndian, stateResponse); err != nil {
		return response, newError(CodeFrameMalformed, "ReadState", err)
	}
	if stateResponse.Error > 0 {
		return response, coded(CodeRequestRefused, "ReadState", stateResponse.Error)
	}
	c.logger.Debug("read state response",
		"ADSState", uint16(stateResponse.ADSState),
		"deviceState", stateResponse.DeviceState)

	return stateResponse.States, nil
}

// DeviceInfo is the PLC's self-reported identity (returned by ReadDeviceInfo).
// DeviceName is a 16-byte null-padded ASCII field; trim at the first null byte
// for display.
type DeviceInfo struct {
	Major      uint8
	Minor      uint8
	Version    uint16
	DeviceName [16]byte
}

// ReadDeviceInfo issues ADS ReadDeviceInfo (cmd 1).
func (c *Client) ReadDeviceInfo(ctx context.Context) (DeviceInfo, error) {
	var response DeviceInfo
	var err error
	// Try to send the request
	resp, err := c.sendRequest(ctx, CommandIDReadDeviceInfo, []byte{})
	if err != nil {
		return response, err
	}

	// Check the response length
	if len(resp) != 24 {
		return response, newError(CodeFrameMalformed, "ReadDeviceInfo", fmt.Errorf("response has %d bytes, want 24", len(resp)))
	}
	type readDeviceInfoResponse struct {
		Error      ReturnCode
		DeviceInfo DeviceInfo
	}
	respBuffer := bytes.NewBuffer(resp)
	deviceInfoResponse := readDeviceInfoResponse{}
	if err = binary.Read(respBuffer, binary.LittleEndian, &deviceInfoResponse); err != nil {
		return response, newError(CodeFrameMalformed, "ReadDeviceInfo", err)
	}
	if deviceInfoResponse.Error > 0 {
		err = coded(CodeRequestRefused, "ReadDeviceInfo", deviceInfoResponse.Error)
		return response, err
	}

	return deviceInfoResponse.DeviceInfo, nil
}

// Process Image I/O, EXPERIMENTAL: raw I/O memory access bypassing the symbol table.
// WARNING: a wrong offset can change physical outputs, and the runtime may overwrite it next scan.

// EXPERIMENTAL: ReadProcessInput reads bytes from the input process image at the given byte offset.
func (c *Client) ReadProcessInput(ctx context.Context, byteOffset uint32, length uint32) ([]byte, error) {
	return c.Read(ctx, uint32(GroupIoImageRwib), byteOffset, length)
}

// EXPERIMENTAL: ReadProcessOutput reads bytes from the output process image at a byte offset.
func (c *Client) ReadProcessOutput(ctx context.Context, byteOffset uint32, length uint32) ([]byte, error) {
	return c.Read(ctx, uint32(GroupIoImageRwob), byteOffset, length)
}

// EXPERIMENTAL: WriteProcessOutput writes bytes to the output process image at a byte offset.
func (c *Client) WriteProcessOutput(ctx context.Context, byteOffset uint32, data []byte) error {
	return c.Write(ctx, uint32(GroupIoImageRwob), byteOffset, data)
}

// EXPERIMENTAL: ReadProcessInputBit reads a single bit from the input process image.
// bitIndex must be 0-7 (bit within a single byte).
func (c *Client) ReadProcessInputBit(ctx context.Context, byteOffset uint32, bitIndex uint8) (bool, error) {
	if bitIndex > 7 {
		return false, invalidArg("bitIndex must be 0-7, got %d", bitIndex)
	}
	bitOffset := uint64(byteOffset)*8 + uint64(bitIndex)
	if bitOffset > math.MaxUint32 {
		return false, invalidArg("byteOffset %d overflow: bit address %d exceeds uint32 max", byteOffset, bitOffset)
	}
	data, err := c.Read(ctx, uint32(GroupIoImageRwix), uint32(bitOffset), 1)
	if err != nil {
		return false, err
	}
	if len(data) < 1 {
		return false, newError(CodeFrameMalformed, "ReadProcessInputBit", fmt.Errorf("response has %d bytes", len(data)))
	}
	return data[0] != 0, nil
}

// EXPERIMENTAL: WriteProcessOutputBit writes a single bit to the output process image.
// bitIndex must be 0-7 (bit within a single byte).
func (c *Client) WriteProcessOutputBit(ctx context.Context, byteOffset uint32, bitIndex uint8, value bool) error {
	if bitIndex > 7 {
		return invalidArg("bitIndex must be 0-7, got %d", bitIndex)
	}
	v := byte(0)
	if value {
		v = 1
	}
	bitOffset := uint64(byteOffset)*8 + uint64(bitIndex)
	if bitOffset > math.MaxUint32 {
		return invalidArg("byteOffset %d overflow: bit address %d exceeds uint32 max", byteOffset, bitOffset)
	}
	return c.Write(ctx, uint32(GroupIoImageRwox), uint32(bitOffset), []byte{v})
}

// EXPERIMENTAL: ReadProcessInputSize returns the size of the input process image in bytes.
func (c *Client) ReadProcessInputSize(ctx context.Context) (uint32, error) {
	data, err := c.Read(ctx, uint32(GroupIoImageRisize), 0, 4)
	if err != nil {
		return 0, err
	}
	if len(data) < 4 {
		return 0, newError(CodeFrameMalformed, "ReadProcessInputSize", fmt.Errorf("response has %d bytes", len(data)))
	}
	return binary.LittleEndian.Uint32(data), nil
}

// EXPERIMENTAL: ClearProcessInputs writes all input process image bytes to zero.
func (c *Client) ClearProcessInputs(ctx context.Context) error {
	return c.Write(ctx, uint32(GroupIoImageCleari), 0, []byte{0})
}

// EXPERIMENTAL: ClearProcessOutputs writes all output process image bytes to zero.
func (c *Client) ClearProcessOutputs(ctx context.Context) error {
	return c.Write(ctx, uint32(GroupIoImageClearo), 0, []byte{0})
}
