// This probe runs inside the isolated replacement MySQL container.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

type streamEvidence struct {
	GTIDs   []string     `json:"gtids"`
	Changes []rowChanges `json:"changes"`
	Commits int          `json:"commits"`
}

type rowChanges struct {
	Operation string  `json:"operation"`
	Table     string  `json:"table"`
	Rows      [][]any `json:"rows"`
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "expected one acknowledged GTID set")
		os.Exit(2)
	}
	evidence, err := readStream(os.Args[1])
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(evidence)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func readStream(checkpoint string) (streamEvidence, error) {
	var evidence streamEvidence
	set, err := mysql.ParseGTIDSet(mysql.MySQLFlavor, checkpoint)
	if err != nil {
		return evidence, err
	}
	syncer := replication.NewBinlogSyncer(replication.BinlogSyncerConfig{
		ServerID:         86,
		Flavor:           mysql.MySQLFlavor,
		Host:             "127.0.0.1",
		Port:             3306,
		User:             "root",
		Password:         os.Getenv("MYSQL_PWD"),
		ReadTimeout:      12 * time.Second,
		DisableRetrySync: true,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	defer syncer.Close()
	stream, err := syncer.StartSyncGTID(set)
	if err != nil {
		return evidence, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer func() { cancel() }()
	for {
		event, err := stream.GetEvent(ctx)
		if errors.Is(err, context.DeadlineExceeded) && evidence.Commits > 0 {
			return evidence, nil
		}
		if err != nil {
			return evidence, err
		}
		switch entry := event.Event.(type) {
		case *replication.GTIDEvent:
			gtid, err := entry.GTIDNext()
			if err != nil {
				return evidence, err
			}
			evidence.GTIDs = append(evidence.GTIDs, gtid.String())
		case *replication.RowsEvent:
			evidence.Changes = append(evidence.Changes, rowChanges{
				Operation: entry.Type().String(),
				Table:     string(entry.Table.Schema) + "." + string(entry.Table.Table),
				Rows:      entry.Rows,
			})
		case *replication.XIDEvent:
			evidence.Commits++
			if evidence.Commits == 1 {
				// The fixture is frozen. Allow time to detect unexpected replay.
				cancel()
				ctx, cancel = context.WithTimeout(context.Background(), time.Second)
			}
		}
	}
}
