package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"mahealget/internal/agent"
	"mahealget/internal/config"
	"mahealget/internal/transport"
)

type identity struct {
	ID  string `json:"id"`
	Key string `json:"key"`
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "host":
		err = runHost(ctx, os.Args[2:], logger)
	case "watch":
		err = runWatch(ctx, os.Args[2:], logger)
	case "version":
		fmt.Println("mahealget 1.0.0")
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		logger.Error("command failed", "error", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: mahealget <host|watch|version> [options]")
	fmt.Fprintln(os.Stderr, "  host  [--id ID] [--key KEY] [--broker URL] [--interval 5s] [--json]")
	fmt.Fprintln(os.Stderr, "  watch <device-id> [--key KEY] [--broker URL] [--once] [--json]")
}

func parseFlags(args []string, setup func(*flag.FlagSet)) (*flag.FlagSet, error) {
	fs := flag.NewFlagSet("", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	setup(fs)
	return fs, fs.Parse(args)
}

func loadIdentity(path, id, key string) (identity, error) {
	if id != "" && key != "" {
		return identity{ID: id, Key: key}, nil
	}

	var ident identity
	data, err := os.ReadFile(path)
	if err == nil {
		if err := json.Unmarshal(data, &ident); err != nil {
			return identity{}, fmt.Errorf("parse identity: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return identity{}, err
	}

	if ident.ID == "" {
		ident.ID = transport.NewID()
	}
	if ident.Key == "" {
		ident.Key = transport.NewSecret()
	}
	if id != "" {
		ident.ID = id
	}
	if key != "" {
		ident.Key = key
	}

	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return identity{}, err
	}
	data, err = json.MarshalIndent(ident, "", "  ")
	if err != nil {
		return identity{}, err
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		return identity{}, err
	}
	return ident, nil
}

type outboundPacket struct {
	topic  string
	packet transport.Packet
}

func enqueueOutbox(ch chan<- outboundPacket, msg outboundPacket) {
	select {
	case ch <- msg:
	default:
	}
}

func runHost(parent context.Context, args []string, logger *slog.Logger) error {
	var id, key, broker, intervalStr string
	var jsonOutput bool
	_, err := parseFlags(args, func(f *flag.FlagSet) {
		f.StringVar(&id, "id", "", "device id")
		f.StringVar(&key, "key", "", "pairing key")
		f.StringVar(&broker, "broker", transport.DefaultBroker, "mqtt broker url")
		f.StringVar(&intervalStr, "interval", "5s", "snapshot interval")
		f.BoolVar(&jsonOutput, "json", false, "print snapshots as json")
	})
	if err != nil {
		return err
	}
	interval, err := time.ParseDuration(intervalStr)
	if err != nil || interval <= 0 {
		return errors.New("invalid interval")
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	ident, err := loadIdentity(filepath.Join(home, ".mahealget", "identity.json"), id, key)
	if err != nil {
		return err
	}

	fmt.Printf("device id:  %s\n", ident.ID)
	fmt.Printf("pairing key: %s\n", ident.Key)
	fmt.Printf("broker:     %s\n", broker)

	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	client, err := transport.Connect(ctx, transport.Config{
		Broker:   broker,
		ID:       ident.ID,
		Key:      ident.Key,
		ClientID: "host-" + ident.ID,
		Will:     true,
	}, logger)
	if err != nil {
		return err
	}
	defer client.Close()

	if err := client.PublishPresence(ctx, "online"); err != nil {
		return err
	}

	collector := agent.Collector{Host: ident.ID, Thresholds: config.Load().Thresholds}
	intervalCh := make(chan time.Duration, 1)
	outbox := make(chan outboundPacket, 16)

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-outbox:
				if err := client.Publish(ctx, msg.topic, msg.packet); err != nil && ctx.Err() == nil {
					logger.Warn("publish failed", "error", err)
				}
			}
		}
	}()

	if err := client.Subscribe(ctx, transport.CommandTopic(ident.ID), func(p transport.Packet) {
		handleCommand(ident.ID, collector, p, intervalCh, cancel, outbox)
	}); err != nil {
		return err
	}

	logger.Info("host online", "device_id", ident.ID, "interval", interval.String())
	sendSnapshot(collector, jsonOutput, outbox)

	timer := time.NewTimer(interval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			offCtx, offCancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = client.PublishPresence(offCtx, "offline")
			offCancel()
			return nil
		case next := <-intervalCh:
			interval = next
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(interval)
			logger.Info("interval updated", "interval", interval.String())
		case <-timer.C:
			sendSnapshot(collector, jsonOutput, outbox)
			timer.Reset(interval)
		}
	}
}

func handleCommand(id string, collector agent.Collector, p transport.Packet, intervalCh chan<- time.Duration, cancel context.CancelFunc, outbox chan<- outboundPacket) {
	cmd := strings.ToLower(strings.TrimSpace(p.Command))
	reply := func(msg string) {
		enqueueOutbox(outbox, outboundPacket{topic: transport.ReplyTopic(id), packet: transport.Packet{Type: transport.TypeResult, Message: msg}})
	}

	switch {
	case cmd == "get":
		snap, err := collector.Collect()
		if err != nil {
			reply("collect error: " + err.Error())
			return
		}
		enqueueOutbox(outbox, outboundPacket{topic: transport.TelemetryTopic(id), packet: transport.Packet{Type: transport.TypeSnapshot, Snapshot: &snap}})
		reply("ok")
	case cmd == "ping":
		reply("pong")
	case cmd == "quit":
		reply("stopping")
		cancel()
	case strings.HasPrefix(cmd, "interval "):
		d, err := time.ParseDuration(strings.TrimSpace(strings.TrimPrefix(p.Command, "interval ")))
		if err != nil || d < time.Second {
			reply("invalid interval")
			return
		}
		select {
		case intervalCh <- d:
		default:
		}
		reply("interval " + d.String())
	default:
		reply("unknown command")
	}
}

func sendSnapshot(collector agent.Collector, jsonOutput bool, outbox chan<- outboundPacket) {
	snap, err := collector.Collect()
	if err != nil {
		slog.Error("collect metrics", "error", err)
		return
	}
	if jsonOutput {
		data, _ := json.Marshal(snap)
		fmt.Println(string(data))
	} else {
		fmt.Printf("%s %s cpu=%.1f%% mem=%.1f%% temp=%.1fC uptime=%ds\n",
			snap.CollectedAt.Format("15:04:05"), snap.Status, snap.CPUUsage, snap.MemoryUsage, snap.MaxTemp, snap.Uptime)
	}
	enqueueOutbox(outbox, outboundPacket{
		topic:  transport.TelemetryTopic(snap.Host),
		packet: transport.Packet{Type: transport.TypeSnapshot, Snapshot: &snap},
	})
}

func runWatch(parent context.Context, args []string, logger *slog.Logger) error {
	key, broker := "", transport.DefaultBroker
	var once, jsonOutput bool
	id, err := parseWatchArgs(args, &key, &broker, &once, &jsonOutput)
	if err != nil {
		return err
	}
	if id == "" {
		return errors.New("device id required")
	}
	if key == "" {
		key = os.Getenv("MAHEALGET_KEY")
	}
	if key == "" {
		fmt.Print("pairing key: ")
		if _, err := fmt.Scan(&key); err != nil {
			return err
		}
	}
	if key == "" {
		return errors.New("pairing key required")
	}

	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	client, err := transport.Connect(ctx, transport.Config{
		Broker:   broker,
		ID:       id,
		Key:      key,
		ClientID: "watch-" + transport.NewID(),
	}, logger)
	if err != nil {
		return err
	}
	defer client.Close()

	received := make(chan struct{}, 4)
	if err := client.Subscribe(ctx, transport.TelemetryTopic(id), func(p transport.Packet) {
		if p.Type != transport.TypeSnapshot || p.Snapshot == nil {
			return
		}
		snap := p.Snapshot
		if jsonOutput {
			data, _ := json.Marshal(snap)
			fmt.Println(string(data))
		} else {
			reason := ""
			if snap.Reason != "" {
				reason = " reason=" + snap.Reason
			}
			fmt.Printf("%s %s cpu=%.1f%% mem=%.1f%% temp=%.1fC uptime=%ds%s\n",
				snap.CollectedAt.Format("15:04:05"), snap.Status, snap.CPUUsage, snap.MemoryUsage, snap.MaxTemp, snap.Uptime, reason)
		}
		select {
		case received <- struct{}{}:
		default:
		}
	}); err != nil {
		return err
	}

	if err := client.Subscribe(ctx, transport.ReplyTopic(id), func(p transport.Packet) {
		fmt.Printf("reply: %s\n", p.Message)
	}); err != nil {
		return err
	}

	if err := client.SubscribeRaw(ctx, transport.PresenceTopic(id), func(state string) {
		fmt.Printf("device %s: %s\n", id, state)
	}); err != nil {
		return err
	}

	if once {
		if err := client.Publish(ctx, transport.CommandTopic(id), transport.Packet{Type: transport.TypeCommand, Command: "get"}); err != nil {
			return err
		}
		select {
		case <-received:
			return nil
		case <-time.After(15 * time.Second):
			return errors.New("no response from device")
		}
	}

	fmt.Println("commands: get, ping, interval <duration>, quit")
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.EqualFold(line, "quit") {
			return nil
		}
		if err := client.Publish(ctx, transport.CommandTopic(id), transport.Packet{Type: transport.TypeCommand, Command: line}); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func parseWatchArgs(args []string, key, broker *string, once, jsonOutput *bool) (string, error) {
	var id string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--once" || arg == "-once":
			*once = true
		case arg == "--json" || arg == "-json":
			*jsonOutput = true
		case strings.HasPrefix(arg, "--key="):
			*key = strings.TrimPrefix(arg, "--key=")
		case arg == "--key" || arg == "-key":
			if i+1 >= len(args) {
				return "", errors.New("--key requires a value")
			}
			i++
			*key = args[i]
		case strings.HasPrefix(arg, "--broker="):
			*broker = strings.TrimPrefix(arg, "--broker=")
		case arg == "--broker" || arg == "-broker":
			if i+1 >= len(args) {
				return "", errors.New("--broker requires a value")
			}
			i++
			*broker = args[i]
		case strings.HasPrefix(arg, "-"):
			return "", fmt.Errorf("unknown flag: %s", arg)
		default:
			id = arg
		}
	}
	return id, nil
}
