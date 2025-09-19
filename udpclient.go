package modbus

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	udpHeaderSize = 7 // UDP Modbus协议头与TCP类似
	udpTimeout    = 10 * time.Second
)

// UDPClientHandler 实现了类似tcpClientHandler的功能，但基于UDP无连接协议
type UDPClientHandler struct {
	udpPackager
	udpTransporter
}

// NewUDPClientHandler 创建udp客户端处理器
func NewUDPClientHandler(address string) *UDPClientHandler {
	h := &UDPClientHandler{}
	h.Address = address
	h.Timeout = udpTimeout

	return h
}

// udpPackager 负责Modbus UDP应用协议封包和解包
type udpPackager struct {
	transactionId uint32
	SlaveId       byte
}

// Verify 确认请求和响应的事务ID、协议ID和单元 ID 是否匹配
func (p *udpPackager) Verify(aduRequest []byte, aduResponse []byte) (err error) {
	if len(aduRequest) < udpHeaderSize || len(aduResponse) < udpHeaderSize {
		return errors.New("modbus: invalid length of ADU request or response")
	}
	// 事务ID匹配
	if binary.BigEndian.Uint16(aduResponse[0:2]) != binary.BigEndian.Uint16(aduRequest[0:2]) {
		return fmt.Errorf("modbus: response transaction id '%v' does not match request '%v'",
			binary.BigEndian.Uint16(aduResponse[0:2]), binary.BigEndian.Uint16(aduRequest[0:2]))
	}
	// 协议ID匹配，通常为0
	if binary.BigEndian.Uint16(aduResponse[2:4]) != binary.BigEndian.Uint16(aduRequest[2:4]) {
		return fmt.Errorf("modbus: response protocol id '%v' does not match request '%v'",
			binary.BigEndian.Uint16(aduResponse[2:4]), binary.BigEndian.Uint16(aduRequest[2:4]))
	}
	// 单元ID (SlaveId) 匹配
	if aduResponse[6] != aduRequest[6] {
		return fmt.Errorf("modbus: response unit id '%v' does not match request '%v'", aduResponse[6], aduRequest[6])
	}
	return nil
}

// Encode 构造Modbus UDP ADU(包括应用头和PDU)
func (p *udpPackager) Encode(pdu *ProtocolDataUnit) ([]byte, error) {
	transactionId := atomic.AddUint32(&p.transactionId, 1)
	adu := make([]byte, udpHeaderSize+1+len(pdu.Data))

	// Transaction identifier
	binary.BigEndian.PutUint16(adu[0:], uint16(transactionId)) // 事务ID高2字节
	// Protocol identifier 固定0
	binary.BigEndian.PutUint16(adu[2:], 0x0000)
	// Length 指后续字节数 = UnitID + Function + Data长度
	length := uint16(1 + 1 + len(pdu.Data))
	binary.BigEndian.PutUint16(adu[4:], length)
	// Unit ID
	adu[6] = p.SlaveId
	// PDU数据
	adu[7] = pdu.FunctionCode
	copy(adu[8:], pdu.Data)
	return adu, nil
}

// Decode 解析Modbus UDP响应，提取PDU
func (p *udpPackager) Decode(adu []byte) (*ProtocolDataUnit, error) {
	if len(adu) < udpHeaderSize+1 {
		return nil, errors.New("modbus: response too short")
	}
	length := binary.BigEndian.Uint16(adu[4:])
	if int(length) != len(adu)-6 {
		return nil, fmt.Errorf("modbus: length mismatch in response: %d != %d", length, len(adu)-6)
	}
	pdu := &ProtocolDataUnit{
		FunctionCode: adu[7],
		Data:         adu[8:],
	}
	return pdu, nil
}

type udpTransporter struct {
	// Connect string
	Address string
	// Connect & Read timeout
	Timeout time.Duration
	// Transmission logger
	Logger *log.Logger

	// UDP connection
	mu   sync.Mutex
	conn net.Conn
}

// Send 发送数据包并读取响应，实现Transporter接口
func (mb *udpTransporter) Send(aduRequest []byte) (aduResponse []byte, err error) {
	mb.mu.Lock()
	defer mb.mu.Unlock()

	if mb.conn == nil {
		if err = mb.connect(); err != nil {
			return nil, errors.New("UDP connection is not established")
		}
	}

	// 设置超时，避免阻塞
	if err = mb.conn.SetDeadline(time.Now().Add(mb.Timeout)); err != nil {
		return nil, err
	}

	// 发送请求
	mb.logf("modbus udp: sending % x", aduRequest)
	if _, err = mb.conn.Write(aduRequest); err != nil {
		return nil, fmt.Errorf("modbus udp write error: %w", err)
	}

	// 读取响应
	resp := make([]byte, 260) // 最大响应长度
	n, err := mb.conn.Read(resp)
	if err != nil {
		return nil, fmt.Errorf("modbus udp read error: %w", err)
	}
	aduResponse = resp[:n]

	mb.logf("modbus udp: received % x", aduResponse)

	return aduResponse, nil
}

// Connect 建立UDP连接
func (mb *udpTransporter) Connect() error {
	mb.mu.Lock()
	defer mb.mu.Unlock()

	return mb.connect()
}

// connect建立UDP连接（其实是Dial封装，UDP无连接）
func (mb *udpTransporter) connect() error {
	if mb.conn != nil {
		return nil
	}

	addr, err := net.ResolveUDPAddr("udp", mb.Address)
	if err != nil {
		return fmt.Errorf("resolve UDP addr error: %w", err)
	}

	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		return fmt.Errorf("dial UDP error: %w", err)
	}
	mb.conn = conn

	return nil
}

// Close 关闭UDP连接
func (mb *udpTransporter) Close() error {
	mb.mu.Lock()
	defer mb.mu.Unlock()

	return mb.close()
}

func (mb *udpTransporter) close() (err error) {
	if mb.conn != nil {
		err = mb.conn.Close()
		mb.conn = nil
	}
	return
}

// logf打印日志
func (mb *udpTransporter) logf(format string, v ...interface{}) {
	if mb.Logger != nil {
		mb.Logger.Printf(format, v...)
	}
}
