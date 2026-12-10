package metalog

// SupportedMetaFrameDecodeVersions 返回本程序解码器明确支持的帧版本副本。
func SupportedMetaFrameDecodeVersions() []uint16 {
	return []uint16{frameVersionV1, frameVersionV2, frameVersionV3, frameVersionV4, frameVersionV5, frameVersionV6, frameVersionV8, frameVersionV9, frameVersionV10, frameVersionV11}
}
