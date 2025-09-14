package main

import (
        "fmt"
        "os"

        "github.com/spf13/cobra"
        "perftest/cmd"
)

var rootCmd = &cobra.Command{
        Use:   "perftest",
        Short: "パフォーマンステスト効率化ツール",
        Long:  `Go言語で作られたパフォーマンステストを効率化するためのCLIツールです。HTTP負荷テスト、メモリ・CPU監視、詳細なレポート生成機能を提供します。`,
}

func init() {
        rootCmd.AddCommand(cmd.LoadCmd)
}

func main() {
        if err := rootCmd.Execute(); err != nil {
                fmt.Fprintln(os.Stderr, err)
                os.Exit(1)
        }
}