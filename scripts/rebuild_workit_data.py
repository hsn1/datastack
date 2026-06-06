from workit_ingestor import rebuild_recent_datasets, resolve_dataset_dir


def main():
    dataset_dir = resolve_dataset_dir()
    rebuild_recent_datasets(dataset_dir=dataset_dir, days_back=30)


if __name__ == "__main__":
    main()
